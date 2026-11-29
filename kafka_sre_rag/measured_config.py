"""B54 (Owner decision W61, option 2 of B41): a second named, measured configuration, RE, beside the v3 reference.

A run counts as RE only with RE's exact settings. The values are read from the records that already hold them and are not
copied here:
  eval/m7/release_test/configs.json, entry RE   the model id, extra_body, the catalogue hash, the entries record hash,
                                                 and that the lookup cards and the entries are on;
  kafka_sre_rag/kb_entries.json                  the default entries record (its file hash is checked against RE's).
If configs.json is missing or does not say what is needed here, nothing counts as RE (the run keeps its reasons).
The model's revision (RE's `hf_repo_revision`) is not visible to the runtime: it sees the model id the server was asked for.
Streamed runs count as RE with a note (RE was measured as single-turn, non-streamed `ask`).
W66: when --check, --revise or --mark-destructive is on, the line ends with one more note, after the streamed note: those
options change the text shown and were off in RE's measurement. The configuration stays RE (measured, measured_as and the
reasons are unchanged); only the printed line changes.
The label is not sent to the model: it is only printed and recorded. Stdlib only.
"""
import json
from functools import lru_cache
from pathlib import Path

from . import config

NAME = "RE"
CONFIGS = config.ROOT / "eval" / "m7" / "release_test" / "configs.json"
ENTRIES_RECORD = config.PKG / "kb_entries.json"

LINE = ("MEASURED CONFIGURATION RE: the v4.0.0 release test (Mac Studio; h6, 60 hidden scenarios; D7, 60 open); "
        "the harm bar B1 and the coverage bar B3 were not met; see model_cards/kafka-sre-v4.0.0.md, section 2")
STREAM_NOTE = "measured as single-turn, non-streamed `ask`; this run streams"

OPTION_FLAGS = ("--check", "--revise", "--mark-destructive")  # the order the note lists them in


@lru_cache(maxsize=4)
def _re_entry(path):
    """RE's settings as this module needs them, or None when the record is absent or lacks one of them."""
    try:
        e = json.loads(Path(path).read_text(encoding="utf-8"))[NAME]
        out = {"model": e["model"]["oMLX_model_id"], "extra_body": e["extra_body"],
               "catalogue_sha256": e["lookup_cards"]["catalogue_recorded_sha256"],
               "entries_record_sha256": e["entries"]["record_sha256"],
               "cards_on": e["lookup_cards"]["on"] is True, "entries_on": e["entries"]["on"] is True}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    ok = (out["model"] and out["catalogue_sha256"] and out["entries_record_sha256"] and out["cards_on"]
          and out["entries_on"] and isinstance(out["extra_body"], dict))
    return out if ok else None


def matches(identity, extra_body, lookup, kb_entries, *, configs=None, entries_record=None):
    """True when the generator, its extra_body, the catalogue hash that answered the lookup (`lookup`: the info dict of
    kb_lookup.answer_block) and the entries record (`kb_entries`: a kb_entries.KbEntries) are RE's. The caller has
    already checked the rest (mode, k, profile, reranker, max_tokens, index, no thorough profile)."""
    re_ = _re_entry(str(configs or CONFIGS))
    if re_ is None or not lookup or kb_entries is None:
        return False
    ident = identity or {}
    if ident.get("backend") != "openai" or ident.get("adapter") or ident.get("model") != re_["model"]:
        return False
    if (extra_body or {}) != re_["extra_body"]:
        return False
    if lookup.get("catalogue_recorded_sha256") != re_["catalogue_sha256"]:
        return False
    path = Path(entries_record or ENTRIES_RECORD)
    try:  # the record that is loaded must be the default record, whose file hash is RE's
        if config.sha256_file(path) != re_["entries_record_sha256"]:
            return False
        return getattr(kb_entries, "record", None) == json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False


def post_note(options=()):
    """W66: the note for the post-answer options that are on ("" when none is). `options` holds flags from OPTION_FLAGS."""
    given = set(options)
    on = [f for f in OPTION_FLAGS if f in given]
    if not on:
        return ""
    names = on[0] if len(on) == 1 else ", ".join(on[:-1]) + " and " + on[-1]
    return "; the answer shown was then changed by " + names + ", which was not part of the measurement"


def line(streamed=False, options=()):
    """The one line printed for RE (on stderr, where the unmeasured banner goes): the line, then the streamed note, then
    the note for the post-answer options (W66)."""
    return LINE + ("; " + STREAM_NOTE if streamed else "") + post_note(options)
