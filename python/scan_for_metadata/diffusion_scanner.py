"""
Core library for scanning AI-generated images for Image Generation Metadata (IGMD).

Classes in this module are intentionally small and stateless (static methods only)
so that each one maps 1:1 to a Java class in the planned Java port:

    FileType / MetaFormat      -> enums
    FileParameters             -> POJO
    HashFunctions              -> static utilities
    TextNormalizer             -> static utilities (EXIF charset + UTF-16 mojibake fix)
    A1111Parser                -> static parser (A1111/Civitai parameter strings)
    ComfyUIParser              -> static parser (NovelAI ComfyUI generation_data,
                                   ComfyUI API workflows incl. AIR resource-stack,
                                   ComfyUI legacy workflows)
    NovelAIParser              -> static parser (NovelAI API / bare PNG JSON)
    SwarmUIParser              -> static parser (SwarmUI sui_image_params)
    MetadataFormatDetector     -> static format detection
    ImageGenerationMetadata    -> entry point (read_metadata / read_metadata_bytes /
                                   contains_image_generation_metadata)
    MetadataScanner            -> file discovery utilities
    ModelScanner               -> .ckpt/.safetensors discovery + hashing
"""
import os
import re
import json
import hashlib
from enum import Enum
from io import BytesIO
from typing import List, Optional, Dict, Any

from PIL import Image
from PIL.ExifTags import TAGS, IFD
from PIL.PngImagePlugin import PngImageFile

# Keys (lowercase) of PNG text chunks that may carry generation metadata.
# "software"/"title"/"author" are context for format detection (e.g.
# software="NovelAI" + description=prompt is NovelAI's bare PNG format).
PNG_METADATA_KEYS = ("parameters", "prompt", "workflow", "generation_data", "description",
                     "comment", "software", "title", "author")

# Global variable for verbose output, default to False
VERBOSE_OUTPUT = False

def set_verbose_output(value: bool):
    """
    Sets the global VERBOSE_OUTPUT flag to enable or disable verbose output.

    Parameters:
    value (bool): If True, enables verbose output; if False, disables it.
    """
    global VERBOSE_OUTPUT
    VERBOSE_OUTPUT = value

class FileParameters:
    """Data container for extracted metadata fields (maps to a Java POJO)."""
    def __init__(self, path: str):
        self.path = path
        self.format: Optional[str] = None            # MetaFormat value, e.g. "A1111", "NovelAI", "ComfyUI"
        self.prompt: Optional[str] = None
        self.negative_prompt: Optional[str] = None
        self.steps: Optional[int] = None
        self.sampler: Optional[str] = None
        self.cfg_scale: Optional[float] = None
        self.seed: Optional[int] = None
        self.width: Optional[int] = None
        self.height: Optional[int] = None
        self.model_hash: Optional[str] = None
        self.model: Optional[str] = None
        self.batch_size: Optional[int] = None
        self.batch_pos: Optional[int] = None
        self.other_parameters: Optional[str] = None
        self.parameters: Optional[str] = None        # raw metadata text (A1111 string / JSON)
        self.aesthetic_score: Optional[float] = None
        self.hyper_network: Optional[str] = None
        self.hyper_network_strength: Optional[float] = None
        self.clip_skip: Optional[int] = None
        self.ensd: Optional[int] = None
        self.prompt_strength: Optional[float] = None
        self.created_date: Optional[str] = None
        self.loras: Optional[List[Dict[str, Any]]] = None          # [{"label","name","weight","base_model","hash"}]
        self.civitai_resources: Optional[List[Dict[str, Any]]] = None
        self.file_size: Optional[int] = None
        self.no_metadata: bool = False

    @property
    def has_metadata(self) -> bool:
        """True if any generation-metadata field was populated."""
        return any([
            self.prompt,
            self.negative_prompt,
            self.sampler,
            self.seed,
            self.cfg_scale,
            self.model,
            self.model_hash,
            self.steps,
            self.width,
            self.height,
            self.parameters,
            self.loras,
        ])

class HashFunctions:
    @staticmethod
    def calculate_hash(file_path: str) -> str:
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            f.seek(0x100000)
            buffer = f.read(0x10000)
            hash_md5.update(buffer)
        return hash_md5.hexdigest()[:8]

    @staticmethod
    def calculate_sha256(file_path: str) -> str:
        sha256 = hashlib.sha256()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                sha256.update(chunk)
        return sha256.hexdigest()

class MetaFormat(Enum):
    A1111 = "A1111"
    NovelAI = "NovelAI"
    InvokeAI = "InvokeAI"
    EasyDiffusion = "EasyDiffusion"
    Fooocus = "Fooocus"
    ComfyUI = "ComfyUI"
    SwarmUI = "SwarmUI"
    StableDiffusion = "Stable Diffusion"
    Unknown = "Unknown"

class FileType(Enum):
    PNG = "PNG"
    JPEG = "JPEG"
    WebP = "WebP"
    Other = "Other"

class TextNormalizer:
    """
    Repairs mangled metadata text.

    Main case: a UTF-16 payload decoded with the wrong byte order (or with the
    EXIF charset marker mis-offset) turns Latin text into CJK/Hangul/Thai
    mojibake. The fix is to re-encode the text as UTF-16LE (cp1200) and decode
    it as UTF-16BE (cp1201) — i.e. swap the byte order — keeping the result
    only when it clearly looks more Latin than the input.
    """

    # Characters that indicate byte-swapped UTF-16: CJK ideographs, Hangul,
    # Thai, CJK punctuation and the general-punctuation block that swapped
    # ASCII byte pairs land in.
    _MOJIBAKE_RE = re.compile(
        r'[\u2000-\u206f\u3000-\u303f\u3100-\u31ff\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af\u0e00-\u0e7f]')

    @classmethod
    def _latin_score(cls, text: str) -> int:
        """Count characters that look like ordinary Latin/ASCII text."""
        return sum(1 for c in text if 32 <= ord(c) <= 126 or 160 <= ord(c) <= 255)

    @classmethod
    def fix_utf16_mojibake(cls, text: str) -> str:
        """
        If text looks like UTF-16 byte-swap mojibake, swap the byte order back
        (encode as UTF-16LE / cp1200, decode as UTF-16BE / cp1201). Returns the
        original text when the swap does not clearly improve it, so genuine
        CJK prompts are left untouched.
        """
        if not text:
            return text
        suspicious = len(cls._MOJIBAKE_RE.findall(text))
        if suspicious < 3:
            return text
        base_score = cls._latin_score(text)
        for enc, dec in (("utf-16-le", "utf-16-be"), ("utf-16-be", "utf-16-le")):
            try:
                # surrogatepass: a wrong-endian decode can leave lone surrogates
                # in the text (e.g. 'ß' U+00DF -> U+DF00, emoji -> U+D83D U+DE4D);
                # the strict utf-16 codec refuses to encode them, which would
                # abort the whole repair. Their swapped bytes decode fine.
                candidate = text.encode(enc, "surrogatepass").decode(dec).lstrip("\ufeff\ufffe")
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
            if (cls._latin_score(candidate) > base_score
                    and len(cls._MOJIBAKE_RE.findall(candidate)) < suspicious):
                return candidate
        return text

    @staticmethod
    def decode_user_comment(raw: bytes) -> str:
        """
        Decode an EXIF UserComment value honouring the EXIF charset markers
        ("ASCII\\0\\0\\0", "UNICODE\\0\\0") and raw UTF-16 BOMs.
        """
        if raw.startswith(b"UNICODE\x00\x00"):      # 9-byte marker
            return raw[9:].decode("utf-16-le", errors="replace")
        if raw.startswith(b"UNICODE\x00"):          # 8-byte variant
            return raw[8:].decode("utf-16-le", errors="replace")
        if raw.startswith(b"ASCII\x00"):            # 8-byte marker
            return raw[8:].decode("ascii", errors="replace")
        if raw[:2] == b"\xff\xfe":
            return raw[2:].decode("utf-16-le", errors="replace")
        if raw[:2] == b"\xfe\xff":
            return raw[2:].decode("utf-16-be", errors="replace")
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            return raw.decode("utf-16-le", errors="replace")

    @classmethod
    def normalize(cls, text: str) -> str:
        """Strip BOMs/NULs (and any leaked EXIF marker word), then repair UTF-16 mojibake."""
        if not isinstance(text, str):
            return text
        text = text.strip().lstrip("\ufeff\ufffe")
        if "\x00" in text:
            # NULs left over from a UTF-16 payload that was decoded as a
            # single-byte codec: dropping them recovers the ASCII text, but a
            # leaked "UNICODE"/"ASCII" marker word may remain in front.
            text = text.replace("\x00", "")
            m = re.match(r'^(?:UNICODE|ASCII)\b', text)
            if m:
                text = text[m.end():].lstrip()
        return cls.fix_utf16_mojibake(text)

# A1111-style "Key: Value" parameter keys, longest/most-specific first so that
# e.g. "Model hash:" is never swallowed by "Model:".
A1111_KEYS = (
    "Model hash", "Model", "Steps", "Sampler", "CFG scale", "Seed", "Size",
    "Denoise", "Clip skip", "Version", "Batch size", "Created Date",
    "Civitai resources",
)
_A1111_KEYS_RE = "|".join(re.escape(k) for k in A1111_KEYS)

class A1111Parser:
    """
    Parses A1111 / Civitai parameter strings such as:

        prompt text, (tags)
        Negative prompt: neg text
        Steps: 46, Sampler: DPM++ 2M Karras, CFG scale: 10, Seed: 123,
        Size: 832x1216, Clip skip: 2, Created Date: ..., Civitai resources: [...]
    """

    @staticmethod
    def parse(text: str, params: Optional[FileParameters] = None) -> FileParameters:
        if params is None:
            params = FileParameters(path=None)
        params.parameters = text

        # Split off the negative prompt: it ends where the first structured
        # "Key: Value" pair resumes (e.g. "Steps:").
        neg_match = re.search(r'Negative prompt:\s*', text)
        if neg_match:
            params.prompt = text[:neg_match.start()].strip().rstrip(',')
            after = text[neg_match.end():]
            tail_match = re.search(r'\b(?:' + _A1111_KEYS_RE + r'):\s', after)
            if tail_match:
                params.negative_prompt = after[:tail_match.start()].strip().rstrip(',')
                tail = after[tail_match.start():]
            else:
                params.negative_prompt = after.strip().rstrip(',')
                tail = ""
        else:
            params.prompt = text.strip().rstrip(',')
            tail = text

        haystack = f"{params.prompt or ''} {tail}"

        def grab_int(pattern: str) -> Optional[int]:
            m = re.search(pattern, haystack)
            return int(m.group(1)) if m else None

        def grab_float(pattern: str) -> Optional[float]:
            m = re.search(pattern, haystack)
            return float(m.group(1)) if m else None

        params.steps = grab_int(r'Steps:\s*(\d+)')
        params.cfg_scale = grab_float(r'CFG scale:\s*([0-9]+(?:\.[0-9]+)?)')
        params.seed = grab_int(r'Seed:\s*(-?\d+)')
        params.clip_skip = grab_int(r'Clip skip:\s*(\d+)')
        params.batch_size = grab_int(r'Batch size:\s*(\d+)')
        params.ensd = grab_int(r'Ensd:\s*(-?\d+)')
        params.model_hash = None
        m = re.search(r'Model hash:\s*([0-9a-fA-F]+)', haystack)
        if m:
            params.model_hash = m.group(1)
        m = re.search(
            r'Model:\s*(.+?)(?:\s*\[\s*([0-9a-fA-F]+)\s*\])?(?=\s*,\s*(?:' + _A1111_KEYS_RE + r'):\s|$)',
            haystack, re.DOTALL)
        if m:
            params.model = m.group(1).strip()
            if m.group(2) and not params.model_hash:
                params.model_hash = m.group(2)
        m = re.search(r'Sampler:\s*(.+?)(?=\s*,\s*(?:' + _A1111_KEYS_RE + r'):\s|$)', haystack, re.DOTALL)
        if m:
            params.sampler = m.group(1).strip()
        m = re.search(r'Size:\s*(\d+)\s*[xX]\s*(\d+)', haystack)
        if m:
            params.width = int(m.group(1))
            params.height = int(m.group(2))
        m = re.search(r'Created Date:\s*(\S+)', haystack)
        if m:
            params.created_date = m.group(1)
        m = re.search(r'Civitai resources:\s*(\[[^\]]*\])', haystack, re.DOTALL)
        if m:
            try:
                resources = json.loads(m.group(1))
                if isinstance(resources, list):
                    params.civitai_resources = resources
            except json.JSONDecodeError:
                pass
        return params

class ComfyUIParser:
    """
    Parses ComfyUI-based metadata:

    * the "generation_data" PNG chunk written by the NovelAI ComfyUI plugin
      (a JSON document with prompt/negativePrompt/steps/cfgScale/seed/... and a
      "models" list, usually with one trailing NUL byte), and
    * the raw ComfyUI workflow graph stored in the "prompt" PNG chunk
      (fallback when generation_data is absent).
    """

    _SAMPLER_TYPES = ("KSampler", "KSampler_A1111")
    _CHECKPOINT_TYPES = ("CheckpointLoaderSimple", "ECHOCheckpointLoaderSimple")
    _LORA_TYPES = ("LoraLoader", "LoraLoaderModelOnly")
    _LORA_TAG_RE = re.compile(r'<lora:([^:]+):([0-9]+(?:\.[0-9]+)?)>')

    @staticmethod
    def _try_json(raw: str) -> Optional[Any]:
        if not raw:
            return None
        text = raw.strip().lstrip("\ufeff")
        if not text:
            return None
        decoder = json.JSONDecoder()
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            # Tolerate trailing garbage (e.g. the extra NUL in generation_data).
            try:
                obj, _ = decoder.raw_decode(text)
                return obj
            except json.JSONDecodeError:
                pass
            # Tolerate a truncated tail (observed in AIR "resource-stack" EXIF
            # comments: the final '}' is lost and a stray replacement character
            # is left behind). Strip up to 32 trailing characters and retry,
            # closing the outermost object/array when needed.
            for cut in range(len(text), max(len(text) - 32, 0), -1):
                t = text[:cut].rstrip()
                if not t:
                    continue
                for closer in ("", "}", "]"):
                    try:
                        obj, _ = decoder.raw_decode(t + closer)
                        return obj
                    except json.JSONDecodeError:
                        continue
            return None

    @staticmethod
    def _as_int(value: Any) -> Optional[int]:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _as_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @classmethod
    def parse_novelai_generation_data(cls, raw: str) -> Optional[FileParameters]:
        """Parse a NovelAI ComfyUI "generation_data" chunk."""
        data = cls._try_json(raw)
        if not isinstance(data, dict):
            return None
        if not any(k in data for k in ("negativePrompt", "samplerName", "steps", "seed")):
            return None
        params = FileParameters(path=None)
        params.parameters = raw
        params.prompt = data.get("prompt")
        params.negative_prompt = data.get("negativePrompt")
        # Values may arrive as JSON numbers or numeric strings.
        params.width = cls._as_int(data.get("width"))
        params.height = cls._as_int(data.get("height"))
        params.steps = cls._as_int(data.get("steps"))
        params.cfg_scale = cls._as_float(data.get("cfgScale"))
        params.seed = cls._as_int(data.get("seed"))
        params.clip_skip = cls._as_int(data.get("clipSkip"))
        params.sampler = data.get("samplerName") or data.get("ksamplerName")
        base = data.get("baseModel")
        if isinstance(base, dict):
            params.model = base.get("modelFileName")
            params.model_hash = base.get("hash")
        loras = []
        for m in data.get("models") or []:
            if isinstance(m, dict) and m.get("type") == "LORA":
                loras.append({
                    "label": m.get("label"),
                    "name": m.get("modelFileName"),
                    "weight": m.get("weight"),
                    "base_model": m.get("baseModel"),
                    "hash": m.get("hash"),
                })
        if loras:
            params.loras = loras
        return params if params.has_metadata else None

    @classmethod
    def parse_api_workflow(cls, raw: str) -> Optional[FileParameters]:
        """
        Parse a ComfyUI API-format workflow graph (the node-id -> node dict
        stored in the "prompt" PNG chunk, or in JPEG EXIF UserComment — including
        the "resource-stack" graphs exported by Assists in Research).

        Extracts the positive/negative prompt, KSampler settings, checkpoint and
        LoRA loaders. Prompt assignment: node _meta.title ("Positive"/"Negative")
        when present, otherwise first text node = positive and second = negative
        by convention.
        """
        wf = cls._try_json(raw)
        if not isinstance(wf, dict) or not wf:
            return None
        params = FileParameters(path=None)
        params.parameters = raw
        titled: Dict[str, str] = {}
        texts: List[str] = []
        for node in wf.values():
            if not isinstance(node, dict):
                continue
            class_type = str(node.get("class_type", ""))
            inputs = node.get("inputs") or {}
            # "CLIPTextEncode" as a substring covers CLIPTextEncode,
            # BNK_CLIPTextEncodeAdvanced, smZ CLIPTextEncode, etc.
            if "CLIPTextEncode" in class_type:
                t = inputs.get("text")
                if isinstance(t, str) and t.strip() and t.strip() != "ECHO_EMPTY":
                    text = t.strip()
                    meta = node.get("_meta") or {}
                    title = str(meta.get("title", "")).lower()
                    if title in ("positive", "negative"):
                        titled[title] = text
                    else:
                        texts.append(text)
            elif class_type in cls._SAMPLER_TYPES:
                if params.seed is None and isinstance(inputs.get("seed"), int):
                    params.seed = inputs["seed"]
                if params.steps is None and isinstance(inputs.get("steps"), int):
                    params.steps = inputs["steps"]
                if params.cfg_scale is None and isinstance(inputs.get("cfg"), (int, float)):
                    params.cfg_scale = float(inputs["cfg"])
                if params.sampler is None and isinstance(inputs.get("sampler_name"), str):
                    params.sampler = inputs["sampler_name"]
            elif class_type in cls._CHECKPOINT_TYPES:
                if params.model is None and isinstance(inputs.get("ckpt_name"), str):
                    params.model = inputs["ckpt_name"]
            elif class_type in cls._LORA_TYPES:
                name = inputs.get("lora_name")
                if isinstance(name, str) and name.strip():
                    params.loras = params.loras or []
                    params.loras.append({
                        "label": None, "name": name.strip(),
                        "weight": cls._as_float(inputs.get("strength_model")),
                        "base_model": None, "hash": None,
                    })
            elif class_type == "LoraTagLoader":
                t = inputs.get("text")
                if isinstance(t, str):
                    for name, weight in cls._LORA_TAG_RE.findall(t):
                        params.loras = params.loras or []
                        params.loras.append({
                            "label": None, "name": name,
                            "weight": float(weight), "base_model": None, "hash": None,
                        })
        if titled.get("positive"):
            params.prompt = titled["positive"]
        if titled.get("negative"):
            params.negative_prompt = titled["negative"]
        if texts:
            if params.prompt is None:
                params.prompt = texts[0]
            if params.negative_prompt is None and len(texts) > 1 and texts[1] != texts[0]:
                params.negative_prompt = texts[1]
        # The AIR "resource-stack" exporter may also carry the prompt and
        # parameters in a double-encoded "extraMetadata" JSON string. Use it
        # only for fields the node graph did not provide.
        for value in wf.values():
            if not isinstance(value, str):
                continue
            meta = cls._try_json(value)
            if not isinstance(meta, dict):
                continue
            if not any(k in meta for k in ("prompt", "negativePrompt", "steps", "seed")):
                continue
            if params.prompt is None:
                params.prompt = meta.get("prompt")
            if params.negative_prompt is None:
                params.negative_prompt = meta.get("negativePrompt")
            if params.steps is None:
                params.steps = cls._as_int(meta.get("steps"))
            if params.cfg_scale is None:
                params.cfg_scale = cls._as_float(meta.get("cfgScale"))
            if params.sampler is None:
                params.sampler = meta.get("sampler")
            if params.seed is None:
                params.seed = cls._as_int(meta.get("seed"))
            break
        return params if params.has_metadata else None

    @classmethod
    def parse_legacy_workflow(cls, raw: str) -> Optional[FileParameters]:
        """
        Parse a ComfyUI legacy (lightgraph) workflow: {"last_node_id", "nodes":
        [{"type", "widgets_values", ...}], "links", ...} as stored in the
        "workflow" PNG chunk.
        """
        wf = cls._try_json(raw)
        if not isinstance(wf, dict) or not isinstance(wf.get("nodes"), list):
            return None
        params = FileParameters(path=None)
        params.parameters = raw
        nodes = wf["nodes"]
        by_id: Dict[Any, dict] = {}
        for node in nodes:
            if isinstance(node, dict):
                by_id[node.get("id")] = node
        # link id -> source node id, for positive/negative slot resolution.
        link_source: Dict[Any, Any] = {}
        for link in wf.get("links") or []:
            if isinstance(link, list) and len(link) >= 2:
                link_source[link[0]] = link[1]

        positive_text: Optional[str] = None
        negative_text: Optional[str] = None
        texts: List[str] = []
        # Resolve the sampler's positive/negative input links to their source
        # CLIPTextEncode nodes (the node array order is not reliable).
        for node in nodes:
            if not isinstance(node, dict):
                continue
            if str(node.get("type", "")) not in ("KSampler", "KSamplerAdvanced"):
                continue
            for slot in node.get("inputs") or []:
                if not isinstance(slot, dict) or slot.get("name") not in ("positive", "negative"):
                    continue
                link_id = slot.get("link")
                if link_id is None or link_id not in link_source:
                    continue
                src = by_id.get(link_source[link_id])
                if not isinstance(src, dict) or src.get("type") != "CLIPTextEncode":
                    continue
                widgets = src.get("widgets_values") or []
                if not (widgets and isinstance(widgets[0], str) and widgets[0].strip()):
                    continue
                text = widgets[0].strip()
                if slot["name"] == "positive" and positive_text is None:
                    positive_text = text
                elif slot["name"] == "negative" and negative_text is None:
                    negative_text = text
        for node in nodes:
            if not isinstance(node, dict):
                continue
            node_type = str(node.get("type", ""))
            widgets = node.get("widgets_values") or []
            if node_type == "CLIPTextEncode":
                if widgets and isinstance(widgets[0], str) and widgets[0].strip():
                    texts.append(widgets[0].strip())
            elif node_type == "KSampler":
                # widgets: [seed, control_after_generate, steps, cfg, sampler, scheduler, denoise]
                try:
                    if params.seed is None:
                        params.seed = int(widgets[0])
                    if params.steps is None:
                        params.steps = int(widgets[2])
                    if params.cfg_scale is None:
                        params.cfg_scale = float(widgets[3])
                    if params.sampler is None:
                        params.sampler = str(widgets[4])
                except (IndexError, TypeError, ValueError):
                    pass
            elif node_type == "KSamplerAdvanced":
                # widgets: [seed, control_after_generate, steps, add_noise, cfg, sampler, scheduler, ...]
                try:
                    if params.seed is None:
                        params.seed = int(widgets[0])
                    if params.steps is None:
                        params.steps = int(widgets[2])
                    if params.cfg_scale is None:
                        params.cfg_scale = float(widgets[4])
                    if params.sampler is None:
                        params.sampler = str(widgets[5])
                except (IndexError, TypeError, ValueError):
                    pass
            elif node_type == "CheckpointLoaderSimple":
                if widgets and isinstance(widgets[0], str) and params.model is None:
                    params.model = widgets[0]
            elif node_type in ("LoraLoader", "LoraLoaderModelOnly") and len(widgets) >= 2:
                if isinstance(widgets[0], str):
                    params.loras = params.loras or []
                    params.loras.append({
                        "label": None, "name": widgets[0],
                        "weight": cls._as_float(widgets[1]),
                        "base_model": None, "hash": None,
                    })
        if positive_text is None and texts:
            positive_text = texts[0]
        if negative_text is None and len(texts) > 1 and texts[1] != texts[0]:
            negative_text = texts[1]
        params.prompt = positive_text
        params.negative_prompt = negative_text
        return params if params.has_metadata else None

class NovelAIParser:
    """
    Parses NovelAI's API-style JSON (a "PromptGenerateRequest" as written by
    NovelAI into the PNG "comment" chunk, or the compact variant with
    steps/sampler/seed/scale/uc). The negative prompt is stored in "uc".
    """

    @staticmethod
    def parse_api_json(raw: str, prompt_fallback: Optional[str] = None) -> Optional[FileParameters]:
        data = ComfyUIParser._try_json(raw)
        if not isinstance(data, dict):
            return None
        if not any(k in data for k in ("steps", "sampler", "seed", "scale", "uncond_scale")):
            return None
        params = FileParameters(path=None)
        params.parameters = raw
        params.prompt = data.get("prompt") or prompt_fallback
        params.negative_prompt = data.get("uc")
        params.steps = ComfyUIParser._as_int(data.get("steps"))
        params.cfg_scale = ComfyUIParser._as_float(data.get("scale"))
        params.seed = ComfyUIParser._as_int(data.get("seed"))
        params.sampler = data.get("sampler")
        params.width = ComfyUIParser._as_int(data.get("width"))
        params.height = ComfyUIParser._as_int(data.get("height"))
        if data.get("strength") is not None:
            params.prompt_strength = ComfyUIParser._as_float(data.get("strength"))
        return params if params.has_metadata else None


class SwarmUIParser:
    """
    Parses SwarmUI metadata: the PNG "parameters" chunk containing
    {"sui_image_params": {prompt, negativeprompt, model, seed, steps, cfgscale,
    sampler, width, height, loras, loraweights, date, ...}}.
    """

    @staticmethod
    def parse(raw: str) -> Optional[FileParameters]:
        data = ComfyUIParser._try_json(raw)
        if not isinstance(data, dict):
            return None
        sui = data.get("sui_image_params") if "sui_image_params" in data else data
        if not isinstance(sui, dict) or not any(k in sui for k in ("prompt", "steps", "seed")):
            return None
        params = FileParameters(path=None)
        params.parameters = raw
        params.prompt = sui.get("prompt")
        params.negative_prompt = sui.get("negativeprompt") or sui.get("negativePrompt")
        params.model = sui.get("model")
        params.seed = ComfyUIParser._as_int(sui.get("seed"))
        params.steps = ComfyUIParser._as_int(sui.get("steps"))
        params.cfg_scale = ComfyUIParser._as_float(sui.get("cfgscale") or sui.get("cfg_scale"))
        params.sampler = sui.get("sampler")
        params.width = ComfyUIParser._as_int(sui.get("width"))
        params.height = ComfyUIParser._as_int(sui.get("height"))
        params.clip_skip = ComfyUIParser._as_int(sui.get("clipstopatlayer"))
        params.created_date = sui.get("date")
        loras = sui.get("loras") or []
        weights = sui.get("loraweights") or []
        if loras:
            params.loras = [
                {
                    "label": None, "name": str(name),
                    "weight": ComfyUIParser._as_float(weights[i]) if i < len(weights) else None,
                    "base_model": None, "hash": None,
                }
                for i, name in enumerate(loras)
            ]
        return params if params.has_metadata else None

class MetadataFormatDetector:
    """Detects which generator format the metadata text(s) come from."""

    _A1111_MARKER_RE = re.compile(
        r'(?:Negative prompt:)|(?:Steps:\s*\d)|(?:Sampler:\s*\S)|(?:CFG scale:\s*[0-9])'
        r'|(?:Seed:\s*-?\d)|(?:Size:\s*\d+[xX]\d+)|(?:Model hash:\s*[0-9a-fA-F]+)'
        r'|(?:Clip skip:\s*\d)')

    @staticmethod
    def looks_like_a1111(text: str) -> bool:
        """True when at least two distinct A1111 "Key: Value" markers are present."""
        if not text:
            return False
        markers = set()
        for m in MetadataFormatDetector._A1111_MARKER_RE.finditer(text):
            markers.add(m.group(0).split(":")[0].strip())
        return len(markers) >= 2

    @staticmethod
    def detect(chunks: Dict[str, str]) -> MetaFormat:
        """
        Detect the format from normalized chunk text, keyed by lowercase
        chunk/key name (e.g. "generation_data", "prompt", "parameters").
        """
        for key, value in chunks.items():
            obj = ComfyUIParser._try_json(value)
            if not isinstance(obj, dict):
                continue
            if ("negativePrompt" in obj or "samplerName" in obj) and (
                    "steps" in obj or "seed" in obj):
                return MetaFormat.NovelAI            # NovelAI ComfyUI generation_data
            if "sui_image_params" in obj:
                return MetaFormat.SwarmUI
            if "uc" in obj and ("scale" in obj or "uncond_scale" in obj):
                return MetaFormat.NovelAI            # NovelAI API JSON
            if any(isinstance(v, dict) and "class_type" in v
                   for v in list(obj.values())[:100]):
                return MetaFormat.ComfyUI            # API-format workflow graph
            if isinstance(obj.get("nodes"), list) and (
                    "last_node_id" in obj or "last_link_id" in obj):
                return MetaFormat.ComfyUI            # legacy lightgraph workflow
        for key in ("parameters", "prompt", "workflow", "description"):
            if MetadataFormatDetector.looks_like_a1111(chunks.get(key) or ""):
                return MetaFormat.A1111
        for key, value in chunks.items():
            obj = ComfyUIParser._try_json(value)
            if isinstance(obj, dict) and "version" in obj and "prompt" in obj:
                return MetaFormat.InvokeAI
        # NovelAI bare PNG: software="NovelAI" (and/or title "AI generated image")
        # with the prompt in the description chunk.
        software = (chunks.get("software") or "").strip().lower()
        if software == "novelai" or (chunks.get("title") or "").strip().lower() == "ai generated image":
            return MetaFormat.NovelAI
        return MetaFormat.Unknown

def _copy_parsed_fields(target: FileParameters, source: FileParameters) -> None:
    """Copy all populated fields from a parsed FileParameters into another."""
    for field in ("prompt", "negative_prompt", "steps", "sampler", "cfg_scale", "seed",
                  "width", "height", "model_hash", "model", "batch_size", "batch_pos",
                  "other_parameters", "parameters", "aesthetic_score", "hyper_network",
                  "hyper_network_strength", "clip_skip", "ensd", "prompt_strength",
                  "created_date", "loras", "civitai_resources"):
        value = getattr(source, field)
        if value is not None:
            setattr(target, field, value)

class ImageGenerationMetadata:
    PNG_MAGIC = b'\x89PNG'
    JPEG_MAGIC = b'\xFF\xD8\xFF'
    WEBP_MAGIC = b'RIFF'

    @staticmethod
    def get_file_type(file_path: str) -> FileType:
        with open(file_path, 'rb') as f:
            header = f.read(12)
            if header.startswith(ImageGenerationMetadata.PNG_MAGIC):
                return FileType.PNG
            elif header.startswith(ImageGenerationMetadata.JPEG_MAGIC):
                return FileType.JPEG
            elif header[:4] == ImageGenerationMetadata.WEBP_MAGIC and header[8:12] == b'WEBP':
                return FileType.WebP
            else:
                return FileType.Other

    @staticmethod
    def read_metadata(file_path: str) -> FileParameters:
        global VERBOSE_OUTPUT
        file_type = ImageGenerationMetadata.get_file_type(file_path)

        if VERBOSE_OUTPUT:
            print(f"Scanning {file_path}...")

        if file_type == FileType.PNG:
            with Image.open(file_path) as image:
                file_parameters = ImageGenerationMetadata._parse_png_info(image, file_path)
        elif file_type in (FileType.JPEG, FileType.WebP):
            with Image.open(file_path) as image:
                file_parameters = ImageGenerationMetadata._parse_exif_info(image, file_path)
        else:
            file_parameters = FileParameters(path=file_path)

        try:
            file_parameters.file_size = os.path.getsize(file_path)
        except OSError:
            pass
        return file_parameters

    @staticmethod
    def read_metadata_bytes(data: bytes) -> FileParameters:
        """
        In-memory variant of read_metadata: parse the image bytes directly
        (no temp file). Used by the process-pool archive workers.
        """
        header = data[:12]
        if header.startswith(ImageGenerationMetadata.PNG_MAGIC):
            file_type = FileType.PNG
        elif header.startswith(ImageGenerationMetadata.JPEG_MAGIC):
            file_type = FileType.JPEG
        elif header[:4] == ImageGenerationMetadata.WEBP_MAGIC and header[8:12] == b'WEBP':
            file_type = FileType.WebP
        else:
            file_type = FileType.Other

        file_parameters = FileParameters(path=None)
        if file_type == FileType.PNG:
            with Image.open(BytesIO(data)) as image:
                file_parameters = ImageGenerationMetadata._parse_png_info(image, None)
        elif file_type in (FileType.JPEG, FileType.WebP):
            with Image.open(BytesIO(data)) as image:
                file_parameters = ImageGenerationMetadata._parse_exif_info(image, None)

        file_parameters.file_size = len(data)
        return file_parameters

    @staticmethod
    def _parse_png_info(image: Image.Image, path: Optional[str]) -> FileParameters:
        file_parameters = FileParameters(path=path)

        chunks: Dict[str, str] = {}
        for key, value in (image.info or {}).items():
            if isinstance(value, bytes):
                try:
                    value = value.decode('utf-8', errors='replace')
                except Exception:
                    continue
            if isinstance(value, str) and key.lower() in PNG_METADATA_KEYS:
                chunks[key.lower()] = TextNormalizer.normalize(value)

        if not chunks:
            return file_parameters

        detected = MetadataFormatDetector.detect(chunks)
        file_parameters.format = detected.value

        parsed: Optional[FileParameters] = None
        if detected == MetaFormat.NovelAI:
            parsed = ComfyUIParser.parse_novelai_generation_data(
                chunks.get("generation_data") or "")
            if parsed is None:
                parsed = NovelAIParser.parse_api_json(
                    chunks.get("comment") or "", prompt_fallback=chunks.get("description"))
        elif detected == MetaFormat.ComfyUI:
            parsed = ComfyUIParser.parse_api_workflow(
                chunks.get("prompt") or chunks.get("workflow") or "")
            if parsed is None:
                parsed = ComfyUIParser.parse_legacy_workflow(
                    chunks.get("workflow") or chunks.get("prompt") or "")
        elif detected == MetaFormat.SwarmUI:
            parsed = SwarmUIParser.parse(
                chunks.get("parameters") or chunks.get("prompt") or "")

        if parsed is None:
            # A1111/Civitai parameter string in any text chunk.
            for key in ("parameters", "prompt", "workflow", "description"):
                value = chunks.get(key)
                if value and MetadataFormatDetector.looks_like_a1111(value):
                    parsed = A1111Parser.parse(value, FileParameters(path=file_parameters.path))
                    file_parameters.format = MetaFormat.A1111.value
                    break

        if parsed is None:
            # Last resort: keep the raw text so detection matches the old
            # behaviour (any non-empty parameters/prompt chunk counts).
            for key in ("parameters", "prompt", "workflow"):
                if chunks.get(key):
                    file_parameters.parameters = chunks[key]
                    break
            return file_parameters

        _copy_parsed_fields(file_parameters, parsed)
        return file_parameters

    @staticmethod
    def _extract_user_comment(image: Image.Image) -> Optional[bytes]:
        """Return the raw EXIF UserComment bytes from any IFD, if present."""
        try:
            exif = image.getexif()
        except Exception:
            return None
        if exif is None:
            return None
        # IFD ids: Exif sub-IFD, IFD1, then IFD0 (id 0).
        for ifd in (IFD.Exif, IFD.IFD1, 0):
            try:
                value = exif.get_ifd(ifd).get(0x9286)
            except Exception:
                continue
            if isinstance(value, bytes):
                return value
            if isinstance(value, str):
                return value.encode("utf-8", errors="replace")
        return None

    @staticmethod
    def _parse_exif_info(image: Image.Image, path: Optional[str]) -> FileParameters:
        file_parameters = FileParameters(path=path)

        raw_comment = ImageGenerationMetadata._extract_user_comment(image)
        if raw_comment is None:
            return file_parameters

        text = TextNormalizer.normalize(TextNormalizer.decode_user_comment(raw_comment))
        file_parameters.parameters = text

        # Some exporters (e.g. Assists in Research) store a full ComfyUI
        # workflow — or SwarmUI JSON — in the EXIF UserComment instead of an
        # A1111 parameter string.
        if text.lstrip().startswith("{"):
            obj = ComfyUIParser._try_json(text)
            if isinstance(obj, dict):
                if any(isinstance(v, dict) and "class_type" in v
                       for v in list(obj.values())[:100]):
                    parsed = ComfyUIParser.parse_api_workflow(text)
                    if parsed is not None:
                        _copy_parsed_fields(file_parameters, parsed)
                        file_parameters.format = MetaFormat.ComfyUI.value
                        return file_parameters
                if "sui_image_params" in obj:
                    parsed = SwarmUIParser.parse(text)
                    if parsed is not None:
                        _copy_parsed_fields(file_parameters, parsed)
                        file_parameters.format = MetaFormat.SwarmUI.value
                        return file_parameters

        if MetadataFormatDetector.looks_like_a1111(text):
            A1111Parser.parse(text, file_parameters)
            file_parameters.format = MetaFormat.A1111.value
        else:
            file_parameters.prompt = text
            file_parameters.format = MetaFormat.Unknown.value
        return file_parameters

    @staticmethod
    def contains_image_generation_metadata(file_path: str) -> bool:
        """
        Returns True if the file contains any image generation metadata.
        """
        try:
            return ImageGenerationMetadata.read_metadata(file_path).has_metadata
        except Exception as e:
            print(f"Error checking metadata for {file_path}: {e}")
            return False

class MetadataScanner:
    @staticmethod
    def get_files(directory: str, extensions: str, ignore_files: Optional[set] = None, recursive: bool = True, exclude_paths: Optional[List[str]] = None) -> List[str]:
        files = []
        for extension in extensions.split(','):
            if recursive:
                for root, _, filenames in os.walk(directory):
                    if exclude_paths and any(root.startswith(p) for p in exclude_paths):
                        continue
                    files.extend([os.path.join(root, f) for f in filenames if f.endswith(extension)])
            else:
                files.extend([os.path.join(directory, f) for f in os.listdir(directory) if f.endswith(extension)])

        if ignore_files:
            files = [f for f in files if f not in ignore_files]

        return files

    @staticmethod
    def get_file(directory: str, extensions: str, ignore_files: Optional[set] = None, recursive: bool = True, exclude_paths: Optional[List[str]] = None) -> Optional[str]:
        """
        Returns the first file that matches the given extensions and criteria.
        """
        files = MetadataScanner.get_files(directory, extensions, ignore_files, recursive, exclude_paths)
        return files[0] if files else None

    @staticmethod
    def scan(files: List[str]) -> List[FileParameters]:
        scanned_files = []
        for file_path in files:
            try:
                file_params = ImageGenerationMetadata.read_metadata(file_path)
                scanned_files.append(file_params)
            except Exception as e:
                print(f"Error scanning {file_path}: {e}")
        return scanned_files

class ModelScanner:
    @staticmethod
    def scan(directory: str) -> List[Dict[str, Any]]:
        models = []
        for root, _, filenames in os.walk(directory):
            for filename in filenames:
                if filename.endswith(('.ckpt', '.safetensors')):
                    file_path = os.path.join(root, filename)
                    relative_path = os.path.relpath(file_path, directory)
                    try:
                        file_hash = HashFunctions.calculate_hash(file_path)
                    except Exception as e:
                        file_hash = None
                        print(f"Error hashing {file_path}: {e}")
                    models.append({
                        "path": relative_path,
                        "filename": os.path.splitext(filename)[0],
                        "hash": file_hash,
                        "is_local": True
                    })
        return models
