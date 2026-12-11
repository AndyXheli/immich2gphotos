"""Merge an iPhone Live Photo (HEIC/JPG photo + MOV/MP4 video) into one Motion Photo file.

Google Photos and Samsung Gallery play these as live/motion photos. Uploading the photo and the
video separately gives two items in Google Photos; one Motion Photo file gives one.

The file layout follows MotionPhoto2 by Petr Vyskocil (MIT licence):
https://github.com/PetrVys/MotionPhoto2
  - the photo keeps its original bytes (HEIC stays HEIC, nothing is re-encoded)
  - Google "GCamera" Motion Photo XMP is written into it with exiftool
  - the video is appended after the photo with a Samsung SEF trailer (HEIC: inside an 'mpvd' box)
"""
import os
import re
import shutil
import struct
import subprocess
import tempfile
import xml.etree.ElementTree as ET

NS = {
    "x": "adobe:ns:meta/",
    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "GCamera": "http://ns.google.com/photos/1.0/camera/",
    "Container": "http://ns.google.com/photos/1.0/container/",
    "Item": "http://ns.google.com/photos/1.0/container/item/",
    "HDRGainMap": "http://ns.apple.com/HDRGainMap/1.0/",
    "xmp": "http://ns.adobe.com/xap/1.0/",
    "photoshop": "http://ns.adobe.com/photoshop/1.0/",
    "mwg-rs": "http://www.metadataworkinggroup.com/schemas/regions/",
    "stArea": "http://ns.adobe.com/xmp/sType/Area#",
    "apple-fi": "http://ns.apple.com/faceinfo/1.0/",
    "stDim": "http://ns.adobe.com/xap/1.0/sType/Dimensions#",
    "hdrgm": "http://ns.adobe.com/hdr-gain-map/1.0/",
    "xmpNote": "http://ns.adobe.com/xmp/note/",
}
for _p, _u in NS.items():
    ET.register_namespace(_p, _u)

# Samsung SEF tag ids, in trailer order
SEF_TAGS = {"MotionPhoto_Data": bytes([0x00, 0x00, 0x30, 0x0a]),
            "MotionPhoto_Version": bytes([0x00, 0x00, 0x31, 0x0a])}
SEFH_VERSION = 107
BOX = 8          # size of an ISO-BMFF box header (mpvd / sefd)
HEIC_BRANDS = (b"heic", b"heix", b"mif1", b"msf1", b"heim", b"heis", b"hevc", b"hevx", b"avif")


class MotionPhotoError(Exception):
    pass


def available():
    return shutil.which("exiftool") is not None


def image_kind(head):
    if head[:2] == b"\xff\xd8":
        return "jpg"
    if head[4:8] == b"ftyp" and head[8:12] in HEIC_BRANDS:
        return "heic"
    return None


def is_video(head):
    return head[4:8] in (b"ftyp", b"wide", b"mdat", b"moov", b"free") and head[8:12] not in HEIC_BRANDS


def video_mime(head):
    return "video/quicktime" if head[4:8] != b"ftyp" or head[8:12] == b"qt  " else "video/mp4"


def _exiftool(*args, timeout=120):
    r = subprocess.run(["exiftool", *args], capture_output=True, timeout=timeout)
    return r.returncode, r.stdout, r.stderr


def keyframe_us(video_path):
    """Time of the Live Photo's key frame (the still), so the motion photo opens on the right frame."""
    try:
        _, out, _ = _exiftool("-X", "-ee", "-n", "-QuickTime:StillImageTime", "-QuickTime:TrackDuration", video_path)
        out = out.decode("utf-8", "replace")
        track = re.search(r"<Track(\d+):StillImageTime>-1<", out).group(1)
        dur = re.search(rf"<Track{track}:TrackDuration>(\d+\.?\d*)<", out).group(1)
        return str(round(float(dur) * 1_000_000))
    except Exception:
        return "-1"


class _Trailer:
    """Samsung SEF trailer that carries the video (port of MotionPhoto2's SamsungTags)."""

    def __init__(self, video, kind):
        self.video, self.kind = video, kind
        self.tags = {"MotionPhoto_Version": b"mpv3"}
        # HEIC keeps the video in an mpvd box and the tag only points at it (dummy data of the same length for now)
        self.tags["MotionPhoto_Data"] = video if kind == "jpg" else b"mpv2___.___."

    def set_image_size(self, size):
        if self.kind == "heic":
            self.tags["MotionPhoto_Data"] = b"mpv2" + struct.pack(">i", size + BOX) + struct.pack(">i", len(self.video))

    def padding(self):
        if self.kind == "heic":
            return BOX
        size = 0
        for tag in SEF_TAGS:
            if tag in self.tags:
                size += len(SEF_TAGS[tag]) + 4 + len(tag)
                if tag == "MotionPhoto_Data":
                    return size
                size += len(self.tags[tag])
        return -1

    def video_size(self):
        return len(self.bytes()) - self.padding()

    def bytes(self):
        data, offsets, lengths = b"", {}, {}
        for tag in SEF_TAGS:
            if tag not in self.tags:
                continue
            tb = SEF_TAGS[tag] + struct.pack("<i", len(tag)) + tag.encode() + self.tags[tag]
            data += tb
            lengths[tag] = len(tb)
            for prev in SEF_TAGS:
                if prev in self.tags:
                    offsets[prev] = len(tb) + offsets.get(prev, 0)
                    if prev == tag:
                        break
        sefh = b"SEFH" + struct.pack("<i", SEFH_VERSION) + struct.pack("<i", len(self.tags))
        for tag in SEF_TAGS:
            if tag in self.tags:
                sefh += SEF_TAGS[tag] + struct.pack("<i", offsets[tag]) + struct.pack("<i", lengths[tag])
        sefh += struct.pack("<i", len(sefh)) + b"SEFT"
        out = b""
        if self.kind == "heic":
            out += self.video + struct.pack(">i", len(data) + len(sefh) + BOX) + b"sefd"
        out += data + sefh
        if self.kind == "heic":
            out = struct.pack(">i", len(out) + BOX) + b"mpvd" + out
        return out


def _xmp(original, image_mime, vmime, video_len, padding, ts):
    q = lambda p, n: f"{{{NS[p]}}}{n}"
    xmpmeta = ET.Element(q("x", "xmpmeta"))
    rdf = ET.SubElement(xmpmeta, q("rdf", "RDF"))
    desc = ET.SubElement(rdf, q("rdf", "Description"), {q("rdf", "about"): ""})
    # keep the photo's own XMP (faces, HDR info, ratings...) except an old container directory
    if original and original.strip():
        try:
            src = ET.fromstring(original)
            for d in src.iter(q("rdf", "Description")):
                for k, v in d.attrib.items():
                    if not k.startswith(f"{{{NS['GCamera']}}}") and k != q("rdf", "about"):
                        desc.set(k, v)
                for child in list(d):
                    if child.tag != q("Container", "Directory") and not child.tag.startswith(f"{{{NS['GCamera']}}}"):
                        desc.append(child)
        except ET.ParseError:
            pass
    desc.set(q("GCamera", "MotionPhoto"), "1")
    desc.set(q("GCamera", "MotionPhotoVersion"), "1")
    desc.set(q("GCamera", "MotionPhotoPresentationTimestampUs"), ts)
    seq = ET.SubElement(ET.SubElement(desc, q("Container", "Directory")), q("rdf", "Seq"))
    for mime, sem, length, pad in ((image_mime, "Primary", 0, padding), (vmime, "MotionPhoto", video_len, 0)):
        li = ET.SubElement(seq, q("rdf", "li"), {q("rdf", "parseType"): "Resource"})
        ET.SubElement(li, q("Container", "Item"), {q("Item", "Mime"): mime, q("Item", "Semantic"): sem,
                                                    q("Item", "Length"): str(length), q("Item", "Padding"): str(pad)})
    return ET.tostring(xmpmeta, encoding="utf-8")


def mux(image_path, video_path, out_path):
    """Write image + video as one Motion Photo to out_path (same format as the image)."""
    if not available():
        raise MotionPhotoError("exiftool isn't installed in the container")
    with open(image_path, "rb") as f:
        head = f.read(16)
    kind = image_kind(head)
    if not kind:
        raise MotionPhotoError("the photo isn't HEIC or JPEG")
    with open(video_path, "rb") as f:
        video = f.read()
    if not is_video(video[:16]):
        raise MotionPhotoError("the Live Photo video isn't a MOV/MP4 file")
    trailer = _Trailer(video, kind)
    _, original, _ = _exiftool("-XMP", "-b", image_path)
    xmp = _xmp(original, "image/heic" if kind == "heic" else "image/jpeg", video_mime(video[:16]),
               trailer.video_size(), trailer.padding(), keyframe_us(video_path))
    with tempfile.TemporaryDirectory(prefix="mp_") as td:
        xmp_file = os.path.join(td, "motion.xmp")
        tagged = os.path.join(td, "photo." + kind)
        with open(xmp_file, "wb") as f:
            f.write(xmp)
        shutil.copyfile(image_path, tagged)
        code, _, err = _exiftool("-q", "-overwrite_original", "-tagsfromfile", xmp_file, "-xmp", tagged)
        if code != 0:
            raise MotionPhotoError("exiftool couldn't write the Motion Photo tags: " + err.decode("utf-8", "replace")[:200])
        with open(tagged, "rb") as f:
            merged = f.read()
    trailer.set_image_size(len(merged))
    with open(out_path, "wb") as f:
        f.write(merged)
        f.write(trailer.bytes())
    return os.path.getsize(out_path)
