#!/usr/bin/env python3
"""PR evidence: the repo's PR rule and the walkthrough videos on each PR.

The rule (.github/pull_request_template.md has the sections to fill in):

- Every PR body has an ``## Evidence`` and a ``## Devil's advocate`` section
  with something in them beyond the template's comments and placeholders.
- A PR that changes the dashboard's source also adds or changes a walkthrough
  spec in ``resurrector/dashboard/app/e2e/walkthrough/``, or says why not with
  a line in its Evidence section: ``Walkthrough: none, because <reason>``.

CI checks the rule on every PR event, body edits included
(.github/workflows/pr-evidence.yml). The videos take two workflows, so the
job that runs a PR's code never holds write access:

- pr-walkthrough.yml runs the walkthrough specs the PR changes with video on,
  then ``prepare`` turns each clip into an mp4 and a GIF next to a
  manifest.json. Read-only token, no secrets; fork PRs run the same way.
- pr-walkthrough-publish.yml (workflow_run, main's code only) downloads that
  folder and ``publish`` checks it as untrusted data, uploads the files to the
  ``walkthroughs`` pre-release with the workflow's own token, and posts one PR
  comment that each push updates: the GIF inline, the mp4 linked.

Standard library only: CI runs it before installing anything, and a local
pre-PR hook runs it with whatever python3 is on PATH.

Commands:
  check          the rule, on a PR body and its changed files
  specs          the walkthrough specs a PR changes, as Playwright arguments
  check-command  the body half of the rule, on a shell command that may create a PR
  prepare        webm to mp4 + GIF and a manifest, in a folder for publish
  publish        check a prepared folder, upload it to the pre-release, post the comment
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

REQUIRED_SECTIONS = ("Evidence", "Devil's advocate")
UI_SOURCE = ("resurrector/dashboard/app/src/", "resurrector/dashboard/app/index.html")
APP_DIR = "resurrector/dashboard/app/"
WALKTHROUGH_DIR = APP_DIR + "e2e/walkthrough/"
# CI hands spec paths to Playwright, which reads them as regexes: names stay plain.
WALKTHROUGH_NAME = re.compile(r"^[a-z0-9][a-z0-9-]*\.spec\.ts$")
COMMENT_MARKER = "<!-- rr-walkthrough-evidence -->"
# Only this account's comments are ours to update; anyone can post the marker.
BOT_LOGIN = "github-actions[bot]"

# A GIF the comment shows inline stays small enough to load on a slow link;
# a bigger one is dropped (the mp4 stays).
GIF_MAX_BYTES = 5 * 1024 * 1024
GIF_STEPS = ((800, 6), (560, 4))

# Where publish keeps the videos: one pre-release whose tag can't start the
# v* release workflows (build-packages.yml, publish-pypi.yml).
RELEASE_TAG = "walkthroughs"
MANIFEST = "manifest.json"
# Limits on what a PR's run can make publish upload: the prepared folder is
# written by the PR's code, so publish trusts nothing in it. The template
# walkthrough (8 s) makes a 106 KB mp4 and an 850 KB GIF.
MAX_CLIPS = 8
MP4_MAX_BYTES = 10 * 1024 * 1024
MANIFEST_MAX_BYTES = 256 * 1024
TITLE_CAP = 200
# GitHub caps a release at 1000 files; publish deletes the oldest other PRs'
# files to stay under this.
ASSET_BUDGET = 900
# Only these authors' PRs, or PRs a maintainer labels, get files on the
# pre-release; anyone else's videos stay in the run artifact.
TRUSTED_AUTHORS = ("OWNER", "MEMBER", "COLLABORATOR")
APPROVE_LABEL = "walkthrough-ok"
# A PR that changes these writes its own pass/fail and video: the comment says so.
RECORDING_FILES = (
    ".github/workflows/pr-walkthrough.yml", "scripts/pr_evidence.py",
    APP_DIR + "playwright.config.ts", APP_DIR + "package.json", APP_DIR + "package-lock.json",
    WALKTHROUGH_DIR + "fixtures.ts", WALKTHROUGH_DIR + "clear-videos.ts",
)
_CONCLUSIONS = ("success", "failure", "neutral", "timed_out", "action_required", "startup_failure", "stale")
# fixtures.ts clipStem(): <spec name>--<title slug>-<8 hex>.
_STEM = re.compile(r"^[a-z0-9][a-z0-9-]{0,180}-[0-9a-f]{8}$")
_SPEC_PATH = re.compile(r"^e2e/walkthrough/[a-z0-9][a-z0-9-]*\.spec\.ts$")
_STATUSES = ("passed", "failed", "timedOut", "skipped", "interrupted")
_SHA = re.compile(r"^[0-9a-f]{40}$")
_REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
# Control characters, line breaks and bidi overrides: none belongs in a title.
_UNPRINTABLE = re.compile("[\x00-\x1f\x7f\u2028\u2029\u200e\u200f\u202a-\u202e\u2066-\u2069]+")

# An unclosed <!-- hides the rest of the body on GitHub, so it hides it here too.
_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)
_HEADING = re.compile(r"^##[ \t]+(.+?)[ \t]*#*[ \t]*$", re.MULTILINE)
_FENCE = re.compile(r"^[ \t]*(```|~~~).*?^[ \t]*\1[ \t]*$", re.DOTALL | re.MULTILINE)
_LINE_DECOR = re.compile(r"^(?:[ \t]*>)*[ \t]*(?:[-*+][ \t]+|\d+[.)][ \t]+)?(?:\[[ xX]\][ \t]+)?")
_PLACEHOLDER = re.compile(r"^(?:todo|tbd|tba|n/?a|wip|none yet|\.\.\.|-|<[^>]*>)[.!]?$", re.IGNORECASE)
_OPT_OUT = re.compile(r"^walkthrough:\s*none,?\s+because\s+(?P<reason>.+)$", re.IGNORECASE)


class EvidenceError(Exception):
    """A step failed in a way the user can act on; the message says how."""


# ---------------------------------------------------------------- the rule

def _norm(heading: str) -> str:
    return heading.strip().replace("\u2019", "'").casefold()


def sections(body: str) -> dict[str, str]:
    """``## Heading`` -> its text, with HTML comments removed. Keys are casefolded."""
    text = _COMMENT.sub("", body.replace("\r\n", "\n"))
    out: dict[str, str] = {}
    matches = list(_HEADING.finditer(text))
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        out.setdefault(_norm(m.group(1)), text[m.end():end].strip())
    return out


def _plain(line: str) -> str:
    """A markdown line without quote, list and checkbox markers or emphasis."""
    return _LINE_DECOR.sub("", line).replace("*", "").replace("`", "").replace("_", " ").strip()


def _is_placeholder_only(text: str) -> bool:
    lines = [_plain(line) for line in text.splitlines()]
    return all(not line or _PLACEHOLDER.match(line) for line in lines)


def check_body(body: str | None) -> list[str]:
    """Problems with a PR body: a required section missing, empty, or only a placeholder."""
    found = sections(body or "")
    problems = []
    for name in REQUIRED_SECTIONS:
        key = _norm(name)
        if key not in found:
            problems.append(f'The PR body has no "## {name}" section.')
        elif _is_placeholder_only(found[key]):
            problems.append(f'The "## {name}" section is empty, or only a placeholder like TODO '
                            "(the template's comments don't count).")
    return problems


def opted_out(evidence: str) -> bool:
    """A ``Walkthrough: none, because <reason>`` line, outside code fences, with a real reason."""
    for line in _FENCE.sub("", evidence).splitlines():
        m = _OPT_OUT.match(_plain(line))
        if m:
            reason = m.group("reason").strip()
            if len(reason) >= 5 and not _PLACEHOLDER.match(reason) and "<" not in reason:
                return True
    return False


def is_ui_source(path: str) -> bool:
    return any(path == p or path.startswith(p) for p in UI_SOURCE)


def is_walkthrough_spec(path: str) -> bool:
    return path.startswith(WALKTHROUGH_DIR) and path.endswith(".spec.ts")


def walkthrough_specs(files: list[str]) -> list[str]:
    """The changed walkthrough specs, relative to the dashboard app (Playwright's root)."""
    return [f[len(APP_DIR):] for f in files if is_walkthrough_spec(f)]


def check_pr(body: str | None, files: list[str]) -> list[str]:
    """The whole rule: the body's sections, plus a walkthrough when the dashboard changed."""
    problems = check_body(body)
    specs = [f for f in files if is_walkthrough_spec(f)]
    for spec in specs:
        if not WALKTHROUGH_NAME.match(Path(spec).name):
            problems.append(f"Rename {spec}: walkthrough specs use lowercase letters, digits and dashes "
                            "(CI passes their paths to Playwright as patterns).")
    ui = [f for f in files if is_ui_source(f)]
    if ui and not specs:
        evidence = sections(body or "").get(_norm("Evidence"), "")
        if not opted_out(evidence):
            shown = ", ".join(ui[:3]) + (f" and {len(ui) - 3} more" if len(ui) > 3 else "")
            problems.append(
                f"This PR changes the dashboard ({shown}) but no walkthrough spec in "
                f"{WALKTHROUGH_DIR}. Add one (CI records it and posts the video), or put "
                '"Walkthrough: none, because <reason>" in the Evidence section.'
            )
    return problems


# ------------------------------------------------- PR creation on a command line

# Bodies of heredocs (<<EOF ... EOF), split out before tokenizing: their text
# is data, never a command, and an apostrophe in it would unbalance shlex.
_HEREDOC = re.compile(r"<<-?[ \t]*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1([^\n]*)\n(.*?)\n[ \t]*\2[ \t]*(?=\n|$)",
                      re.DOTALL)
_ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_WRAPPERS = {"command", "exec", "env", "time", "nohup", "sudo", "!"}
_BOUNDARY = set(";&|()\n")
_BODY_FLAGS = ("--body", "-b")
_FILE_FLAGS = ("--body-file", "-F")


@dataclass
class PRBody:
    """What a ``gh pr create`` call would send: ``text``, or None when it can't be told."""

    text: str | None
    why_unknown: str = ""


def _split_heredocs(command: str) -> tuple[str, list[str]]:
    bodies: list[str] = []

    def keep_opener(m: re.Match) -> str:
        bodies.append(m.group(4))
        return f"<<{m.group(1)}{m.group(2)}{m.group(1)}{m.group(3)}"

    return _HEREDOC.sub(keep_opener, command), bodies


def _tokens(text: str) -> list[str]:
    lex = shlex.shlex(text, posix=True, punctuation_chars=";&|()\n")
    lex.whitespace = " \t\r"
    lex.whitespace_split = True
    return list(lex)


def _is_boundary(token: str) -> bool:
    return bool(token) and all(c in _BOUNDARY for c in token)


def _flag_value(args: list[str], names: tuple[str, ...]) -> str | None:
    for i, arg in enumerate(args):
        if arg in names and i + 1 < len(args):
            return args[i + 1]
        for name in names:
            if name.startswith("--") and arg.startswith(name + "="):
                return arg.split("=", 1)[1]
    return None


def pr_create_bodies(command: str, cwd: str | None = None) -> list[PRBody]:
    """One entry per ``gh pr create`` (or ``gh pr new``) the command runs.

    Only a real invocation counts: the words at a command's start (after
    ``;``, ``&&``, ``|``, a newline or ``(``, past ``VAR=x`` and ``command``),
    not inside quotes, a commit message or a heredoc. ``--help`` and ``--web``
    don't create a PR from this body, so they don't count either. A body the
    command line doesn't show (stdin, a ``$VAR``, a file that can't be read) is
    unknown: CI's Evidence check judges that one.
    """
    stripped, heredocs = _split_heredocs(command)
    try:
        tokens = _tokens(stripped)
    except ValueError:
        return []  # unbalanced quotes: gh would fail anyway, and CI is the gate
    here = Path(cwd or ".")
    found: list[PRBody] = []
    for i, tok in enumerate(tokens):
        if tok == "cd" and (i == 0 or _is_boundary(tokens[i - 1])) and i + 1 < len(tokens):
            target = os.path.expanduser(tokens[i + 1])
            here = here / target if not os.path.isabs(target) else Path(target)
            continue
        if tokens[i:i + 2] != ["gh", "pr"] or i + 2 >= len(tokens) or tokens[i + 2] not in ("create", "new"):
            continue
        j = i - 1
        while j >= 0 and (_ASSIGNMENT.match(tokens[j]) or tokens[j] in _WRAPPERS):
            j -= 1
        if j >= 0 and not _is_boundary(tokens[j]):
            continue
        end = i + 3
        while end < len(tokens) and not _is_boundary(tokens[end]):
            end += 1
        args = tokens[i + 3:end]
        if any(a in ("--help", "-h", "--web", "-w") for a in args):
            continue
        found.append(_body_of(args, heredocs, here))
    return found


def _body_of(args: list[str], heredocs: list[str], here: Path) -> PRBody:
    body = _flag_value(args, _BODY_FLAGS)
    if body is not None:
        if "$" not in body:
            return PRBody(body)
        if "<<" in body and heredocs:
            return PRBody("\n".join(heredocs))  # --body "$(cat <<'EOF' ... EOF)"
        return PRBody(None, "the body comes from a shell variable or command")
    path = _flag_value(args, _FILE_FLAGS)
    if path is not None:
        if path == "-":
            return PRBody("\n".join(heredocs)) if heredocs else PRBody(None, "the body comes from stdin")
        path = os.path.expanduser(path.replace("${PWD}", str(here)).replace("$PWD", str(here)))
        if "$" in path:
            return PRBody(None, "the body file's path holds a shell variable")
        p = Path(path) if os.path.isabs(path) else here / path
        try:
            return PRBody(p.read_text(encoding="utf-8"))
        except OSError as e:
            return PRBody(None, f"can't read {p}: {e.strerror}")
    # --fill takes commit messages; neither sends the template's sections.
    return PRBody("")


# ------------------------------------------------------- video conversion

def _ffmpeg() -> str:
    exe = shutil.which("ffmpeg")
    if not exe:
        raise EvidenceError("ffmpeg isn't on PATH. Install it (macOS: brew install ffmpeg; Ubuntu: apt-get install ffmpeg).")
    return exe


def _run(cmd: list[str]) -> None:
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        tail = "\n".join(proc.stderr.strip().splitlines()[-5:])
        raise EvidenceError(f"{Path(cmd[0]).name} failed ({proc.returncode}): {tail}")


def to_mp4(src: Path, dest: Path) -> Path:
    """H.264 + faststart: plays in any browser and starts before the whole file arrives."""
    _run([_ffmpeg(), "-y", "-loglevel", "error", "-i", str(src), "-c:v", "libx264", "-preset", "veryfast",
          "-crf", "28", "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-an", str(dest)])
    return dest


def to_gif(src: Path, dest: Path, max_bytes: int = GIF_MAX_BYTES) -> Path | None:
    """A looping GIF preview, smaller steps until it fits ``max_bytes``; None if none does."""
    for width, fps in GIF_STEPS:
        graph = (f"fps={fps},scale={width}:-1:flags=lanczos,split[a][b];"
                 "[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer")
        _run([_ffmpeg(), "-y", "-loglevel", "error", "-i", str(src), "-vf", graph, "-loop", "0", str(dest)])
        if dest.stat().st_size <= max_bytes:
            return dest
    dest.unlink(missing_ok=True)
    return None


# ------------------------------------------------------------------ prepare

@dataclass
class Clip:
    stem: str
    spec: str
    title: str
    status: str
    retry: int = 0
    webm: Path | None = None
    # File names in the prepared folder; None when that file wasn't made.
    mp4: str | None = None
    gif: str | None = None
    converted: bool = True
    mp4_url: str | None = None
    gif_url: str | None = None
    mp4_bytes: int = 0
    # Publish's own words for what went wrong, never text from the folder.
    problems: list[str] = field(default_factory=list)


def collect(videos: Path, specs: list[str] | None, notes: list[str] | None = None) -> list[Clip]:
    """The clips the walkthrough fixture saved, limited to ``specs`` when given."""
    clips = []
    for meta_path in sorted(videos.glob("*.json")):
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            if notes is not None:
                notes.append(f"Skipped {meta_path.name}: unreadable ({e}).")
            continue
        webm = meta_path.with_suffix(".webm")
        if not webm.exists():
            continue
        spec = meta.get("spec", "")
        if specs and not (spec and any(s.endswith(spec) for s in specs)):
            continue
        clips.append(Clip(meta_path.stem, spec, meta.get("title", meta_path.stem), meta.get("status", "unknown"),
                          retry=int(meta.get("retry") or 0), webm=webm))
    return clips


def prepare(args: argparse.Namespace) -> int:
    """An mp4, a GIF and a manifest entry per clip, in ``--out``, for ``publish``.

    Runs in the job that ran the PR's code, so publish trusts none of it.
    """
    videos, out = Path(args.videos), Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    specs = _read_lines(args.specs_from) if args.specs_from else None
    notes: list[str] = []
    clips = collect(videos, specs, notes) if videos.is_dir() else []
    for c in clips:
        # One bad clip (a run killed mid-recording) mustn't cost the others their video.
        try:
            c.mp4 = to_mp4(c.webm, out / f"{c.stem}.mp4").name
            gif = to_gif(c.webm, out / f"{c.stem}.gif")
        except EvidenceError as e:
            c.converted = False
            notes.append(f"{c.stem}: {e}")
            continue
        c.gif = gif.name if gif else None
    manifest = {"pr": args.pr, "sha": args.sha, "clips": [
        {"stem": c.stem, "spec": c.spec, "title": c.title, "status": c.status, "retry": c.retry,
         "mp4": c.mp4, "gif": c.gif, "converted": c.converted} for c in clips]}
    (out / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    for n in notes:
        print(n, file=sys.stderr)
    print(f"Prepared {len(clips)} clip(s) in {out}.")
    return 0


# ------------------------------------------------------------------ publish

RELEASE_NOTES = (
    "Walkthrough videos for this repo's PRs, uploaded by .github/workflows/pr-walkthrough-publish.yml. "
    "Each PR's evidence comment links its own files, and each push that records a walkthrough replaces "
    "that PR's files. Not a software release."
)


def _code(text: object) -> str:
    """Untrusted text as an inline code span: GitHub renders no links, images,
    mentions, issue references or HTML inside one."""
    s = _UNPRINTABLE.sub(" ", text if isinstance(text, str) else "").replace("`", "'").strip()
    return f"`{s[:TITLE_CAP].strip()}`" if s else ""


def load_manifest(folder: Path) -> tuple[list[Clip], list[str]]:
    """The clips and notes from a prepared folder, checked field by field.

    A PR's code wrote the folder: a field that fails its check is dropped or
    replaced, never passed on. Its PR number isn't read at all; publish finds
    the PR from the workflow_run event. Raises when the manifest is unusable.
    """
    path = folder / MANIFEST
    if path.is_symlink() or not path.is_file():
        raise EvidenceError(f"{path} is missing; the recording run made no manifest.")
    if path.stat().st_size > MANIFEST_MAX_BYTES:
        raise EvidenceError(f"{path} is over {MANIFEST_MAX_BYTES // 1024} KB; not reading it.")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as e:  # UnicodeDecodeError is a ValueError
        raise EvidenceError(f"{path} isn't JSON: {e}") from None
    raw = data.get("clips") if isinstance(data, dict) else None
    raw = raw if isinstance(raw, list) else []
    notes = []
    if len(raw) > MAX_CLIPS:
        notes.append(f"Only the first {MAX_CLIPS} of {len(raw)} clips are shown.")
    clips = []
    for n, item in enumerate(raw[:MAX_CLIPS], 1):
        stem = item.get("stem") if isinstance(item, dict) else None
        if not isinstance(stem, str) or not _STEM.match(stem):
            notes.append(f"Clip {n} had no valid name, so it was skipped.")
            continue
        spec, title, status, retry = (item.get(k) for k in ("spec", "title", "status", "retry"))
        clips.append(Clip(
            stem=stem,
            spec=spec if isinstance(spec, str) and _SPEC_PATH.match(spec) else "",
            title=title if isinstance(title, str) else "",
            status=status if status in _STATUSES else "unknown",
            retry=retry if type(retry) is int and 0 <= retry <= 9 else 0,
            # Only the names prepare writes: nothing else in the folder is read.
            mp4=f"{stem}.mp4" if item.get("mp4") == f"{stem}.mp4" else None,
            gif=f"{stem}.gif" if item.get("gif") == f"{stem}.gif" else None,
            converted=item.get("converted") is not False,
        ))
    return clips, notes


def _file_problem(path: Path, kind: str) -> str | None:
    """Why ``path`` can't be uploaded as a ``kind`` ("mp4" or "gif"), or None."""
    if path.is_symlink() or not path.is_file():
        return "the file is missing"
    size, cap = path.stat().st_size, GIF_MAX_BYTES if kind == "gif" else MP4_MAX_BYTES
    if size == 0:
        return "the file is empty"
    if size > cap:
        return f"{size // 2**20} MB, over the {cap // 2**20} MB limit"
    with path.open("rb") as fh:
        head = fh.read(12)
    if kind == "gif" and head[:6] not in (b"GIF87a", b"GIF89a"):
        return "the file isn't a GIF"
    if kind == "mp4" and head[4:8] != b"ftyp":
        return "the file isn't an mp4"
    return None


def _status(c: Clip) -> str:
    if c.status == "passed" and c.retry:
        return f"**FLAKY**: passed on retry {c.retry}"
    return "passed" if c.status == "passed" else f"**{c.status.upper()}**"


def _size(n: int) -> str:
    return f"{n / 2**20:.1f} MB" if n >= 2**20 else f"{max(1, round(n / 1024))} KB"


def asset_url(repo: str, name: str) -> str:
    return f"https://github.com/{repo}/releases/download/{RELEASE_TAG}/{name}"


def render_comment(clips: list[Clip], sha: str, repo: str, run_url: str | None, notes: list[str],
                   artifact_url: str | None = None, conclusion: str | None = None, held: bool = False) -> str:
    """The PR comment. Titles come from the PR's code, so they appear only as code spans.

    ``held``: the PR's author is outside the project and no maintainer has
    approved it, so the videos stay in the run artifact.
    """
    artifact = f"[run artifact]({artifact_url})" if artifact_url else "run artifact"
    lines = [COMMENT_MARKER, f"### Walkthrough videos for {sha[:7]}", ""]
    if held:
        lines += [f"This PR is from outside the project, so its videos aren't posted here until a maintainer "
                  f"adds the `{APPROVE_LABEL}` label and re-runs the recording. They're in the {artifact} "
                  "(GitHub sign-in needed).", ""]
    if not clips:
        lines.append("No walkthrough video was recorded.")
    for c in clips:
        where = f" in `{c.spec}`" if c.spec else ""
        lines.append(f"**{_code(c.title) or f'`{c.stem}`'}**{where}: {_status(c)}")
        if c.gif_url:
            lines.append(f"![{c.stem}]({c.gif_url})")
        if c.mp4_url:
            lines.append(f"[Full video (mp4, {_size(c.mp4_bytes)}, downloads)]({c.mp4_url})")
        if not c.converted:
            lines.append("Part of this clip couldn't be converted; the recording run's log says why.")
        elif c.mp4 and not c.gif and not held:
            lines.append(f"The GIF preview was over {GIF_MAX_BYTES // 2**20} MB, so only the mp4 is linked.")
        lines.extend(c.problems)
        if not (held or c.gif_url or c.mp4_url or c.problems) and c.converted:
            lines.append("No video for this clip.")
        lines.append("")
    run = f"[recording run]({run_url})" if run_url else "recording run"
    result = f" (result: {conclusion})" if conclusion in _CONCLUSIONS else ""
    lines.append(f"Recorded by the {run}{result}. The files are on the "
                 f"[`{RELEASE_TAG}` pre-release](https://github.com/{repo}/releases/tag/{RELEASE_TAG}); "
                 "each push that records a walkthrough replaces this PR's files.")
    lines.extend(f"Note: {n}" for n in notes)
    return "\n".join(lines).rstrip() + "\n"


def _gh(args: list[str], payload: dict | None = None) -> str:
    proc = subprocess.run(["gh", *args], input=json.dumps(payload) if payload is not None else None,
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise EvidenceError(f"gh {' '.join(args[:3])} failed: {proc.stderr.strip()[:300]}")
    return proc.stdout


def _ours(comment: dict) -> bool:
    return comment.get("login") == BOT_LOGIN and str(comment.get("head", "")).startswith(COMMENT_MARKER)


def post_comment(repo: str, pr: int, body: str, gh=None) -> str:
    """Create the evidence comment, or update the one this bot posted before.

    A comment someone else posted with the marker is left alone: updating it
    would hand them the evidence to edit, and GitHub refuses it anyway.
    """
    gh = gh or _gh
    listing = gh(["api", f"repos/{repo}/issues/{pr}/comments", "--paginate", "--jq",
                  '.[] | {id: .id, login: .user.login, head: ((.body // "")[0:80])} | @json'])
    ours = [c for c in (json.loads(line) for line in listing.splitlines() if line.strip()) if _ours(c)]
    if ours:
        gh(["api", "-X", "PATCH", f"repos/{repo}/issues/comments/{ours[0]['id']}", "--input", "-"], {"body": body})
        return "updated"
    gh(["api", "-X", "POST", f"repos/{repo}/issues/{pr}/comments", "--input", "-"], {"body": body})
    return "posted"


def find_prs(repo: str, head_repo: str, head_branch: str, head_sha: str, gh=None) -> list[dict]:
    """Open PRs whose head is the recorded commit, found from the event's fields.

    The prepared folder's own PR number is never used: a PR's run can write
    any number there.
    """
    gh = gh or _gh
    owner = head_repo.split("/", 1)[0]
    listing = gh(["api", "-X", "GET", f"repos/{repo}/pulls", "-f", f"head={owner}:{head_branch}",
                  "-f", "state=open", "--jq",
                  ".[] | {number, sha: .head.sha, repo: .head.repo.full_name, "
                  "author: .author_association, labels: [.labels[].name]} | @json"])
    prs = [json.loads(line) for line in listing.splitlines() if line.strip()]
    return [p for p in prs if p.get("sha") == head_sha and p.get("repo") == head_repo]


def release_assets(repo: str, gh=None) -> dict[str, int]:
    """The pre-release's assets, name to id; makes the pre-release on first use."""
    gh = gh or _gh
    lookup = ["api", f"repos/{repo}/releases/tags/{RELEASE_TAG}", "--jq", ".id"]
    try:
        release_id = gh(lookup).strip()
    except EvidenceError as e:
        if "404" not in str(e):
            raise
        try:
            gh(["release", "create", RELEASE_TAG, "--repo", repo, "--prerelease", "--latest=false",
                "--title", "PR walkthrough videos", "--notes", RELEASE_NOTES])
        except EvidenceError:
            pass  # another PR's publish made it first; the lookup below finds it
        release_id = gh(lookup).strip()
    listing = gh(["api", f"repos/{repo}/releases/{release_id}/assets", "--paginate",
                  "--jq", '.[] | "\\(.id) \\(.name)"'])
    assets = {}
    for line in listing.splitlines():
        if line.strip():
            asset_id, name = line.split(" ", 1)
            assets[name] = int(asset_id)
    return assets


def _delete_asset(repo: str, asset_id: int, gh) -> bool:
    try:
        gh(["api", "-X", "DELETE", f"repos/{repo}/releases/assets/{asset_id}"])
        return True
    except EvidenceError as e:
        print(f"::warning::Couldn't delete release file {asset_id}: {e}")
        return False


def _make_room(repo: str, assets: dict[str, int], prefix: str, needed: int, gh) -> None:
    """Delete the oldest other PRs' files when this upload would pass ASSET_BUDGET."""
    over = len(assets) + needed - ASSET_BUDGET
    if over <= 0:
        return
    for asset_id, name in sorted((i, n) for n, i in assets.items() if not n.startswith(prefix))[:over]:
        print(f"::notice::The {RELEASE_TAG} pre-release is near GitHub's 1000-file cap; deleting its oldest file, {name}.")
        if _delete_asset(repo, asset_id, gh):
            del assets[name]


def _summary(body: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(body.replace(COMMENT_MARKER, "") + "\n")


def _publish_pr(args: argparse.Namespace, pr: dict, clips: list[Clip], notes: list[str], gh) -> None:
    number = pr["number"]
    files = gh(["api", f"repos/{args.repo}/pulls/{number}/files", "--paginate", "--jq", ".[].filename"]).splitlines()
    touched = [f for f in RECORDING_FILES if f in files]
    if touched:
        notes.append("This PR changes how the videos are recorded (" + ", ".join(f"`{f}`" for f in touched)
                     + "), so the videos and their pass/fail come from the PR's own recording code.")
    held = pr.get("author") not in TRUSTED_AUTHORS and APPROVE_LABEL not in (pr.get("labels") or [])
    artifact = f"[run artifact]({args.artifact_url})" if args.artifact_url else "run artifact"
    prefix, kept = f"pr{number}-", set()
    assets: dict[str, int] = {}
    if not held:
        assets = release_assets(args.repo, gh)
        _make_room(args.repo, assets, prefix, sum(1 for c in clips for k in ("gif", "mp4") if getattr(c, k)), gh)
        with tempfile.TemporaryDirectory() as stage:
            for c in clips:
                for kind in ("gif", "mp4"):
                    name = getattr(c, kind)
                    if not name:
                        continue
                    problem = _file_problem(Path(args.dir) / name, kind)
                    if problem:
                        c.problems.append(f"The {kind} failed publish's checks ({problem}), so it isn't shown.")
                        continue
                    asset = f"{prefix}{args.head_sha[:7]}-{name}"
                    staged = Path(stage) / asset
                    shutil.copyfile(Path(args.dir) / name, staged)
                    try:
                        if asset in assets:  # a re-run of the same commit
                            gh(["api", "-X", "DELETE", f"repos/{args.repo}/releases/assets/{assets[asset]}"])
                        gh(["release", "upload", RELEASE_TAG, str(staged), "--repo", args.repo])
                    except EvidenceError as e:
                        print(f"::warning::Uploading {asset} failed: {e}")
                        c.problems.append(f"Uploading the {kind} failed; it's in the {artifact}.")
                        continue
                    setattr(c, f"{kind}_url", asset_url(args.repo, asset))
                    if kind == "mp4":
                        c.mp4_bytes = staged.stat().st_size
                    kept.add(asset)
    body = render_comment(clips, args.head_sha, args.repo, args.run_url, notes, args.artifact_url,
                          args.conclusion, held)
    _summary(body)
    print(f"Evidence comment {post_comment(args.repo, number, body, gh)} on #{number}.")
    # Only once the comment links new files do this PR's older ones go; when
    # nothing new went up, the old ones stay.
    if kept:
        for name, asset_id in assets.items():
            if name.startswith(prefix) and name not in kept:
                _delete_asset(args.repo, asset_id, gh)


def publish(args: argparse.Namespace, gh=None) -> int:
    """Upload a prepared folder's videos and post the comment. Runs main's code only."""
    gh = gh or _gh
    if os.environ.get("GITHUB_ACTIONS") != "true" and not args.yes:
        raise EvidenceError("publish uploads to this repo's walkthroughs pre-release and comments on PRs; "
                            "pr-walkthrough-publish.yml runs it. To run it by hand anyway, pass --yes.")
    if not (_SHA.match(args.head_sha) and _REPO.match(args.repo) and _REPO.match(args.head_repo)
            and args.head_branch and "\n" not in args.head_branch):
        raise EvidenceError("--head-sha takes a full commit SHA, --repo and --head-repo owner/name, "
                            "--head-branch a branch name.")
    if args.artifact_url and not args.artifact_url.startswith(f"https://github.com/{args.repo}/"):
        raise EvidenceError("--artifact-url must be a link into this repo.")
    try:
        clips, notes = load_manifest(Path(args.dir))
    except EvidenceError as e:
        # The PR's run wrote the folder: a broken one isn't this repo's failure.
        print(f"::warning::Nothing published: {e}")
        return 0
    prs = find_prs(args.repo, args.head_repo, args.head_branch, args.head_sha, gh)
    if not prs:
        print(f"No open PR has {args.head_repo}@{args.head_sha[:7]} as its head (a newer push, or closed), "
              "so nothing was published.")
        return 0
    for pr in prs:
        _publish_pr(args, pr, copy.deepcopy(clips), list(notes), gh)
    return 0


# --------------------------------------------------------------------- cli

def _read_lines(path: str) -> list[str]:
    return [line.strip() for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def _check_command(hook: bool) -> int:
    if hook:
        event = json.load(sys.stdin)
        command = (event.get("tool_input") or {}).get("command", "")
        bodies = pr_create_bodies(command, event.get("cwd"))
    else:
        bodies = pr_create_bodies(sys.stdin.read(), os.getcwd())
    problems = [p for b in bodies if b.text is not None for p in check_body(b.text)]
    if not problems:
        return 0  # silent: a hook runs on every shell command
    print("Blocked by the repo's PR rule (scripts/pr_evidence.py):\n- " + "\n- ".join(dict.fromkeys(problems))
          + "\nFill in .github/pull_request_template.md's sections in a file and pass it with --body-file.",
          file=sys.stderr)
    return 2 if hook else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pr_evidence.py", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("check", help="the rule, on a PR body and its changed files")
    p.add_argument("--body-file", required=True)
    p.add_argument("--files-from", help="changed file paths, one per line (deleted files left out)")

    p = sub.add_parser("specs", help="the walkthrough specs a PR changes, relative to the dashboard app")
    p.add_argument("--files-from", required=True)

    p = sub.add_parser("check-command", help="the body half of the rule, on a shell command (stdin)")
    p.add_argument("--hook", action="store_true",
                   help="read a Claude Code PreToolUse event on stdin; exit 2 with the reasons to block")

    p = sub.add_parser("prepare", help="convert the walkthrough clips for publish (the recording job)")
    p.add_argument("--videos", required=True, help="the folder the walkthrough fixture saved clips to")
    p.add_argument("--specs-from", help="walkthrough spec paths this PR changed, one per line")
    p.add_argument("--out", required=True, help="where to write the mp4s, GIFs and manifest.json")
    p.add_argument("--pr", type=int, default=0)
    p.add_argument("--sha", default="")

    p = sub.add_parser("publish", help="check a prepared folder, upload it, post the comment (main's code only)")
    p.add_argument("--dir", required=True, help="the prepared folder, from the recording run's artifact")
    p.add_argument("--repo", required=True, help="owner/name of this repo")
    p.add_argument("--head-sha", required=True, help="the recorded commit, from the workflow_run event")
    p.add_argument("--head-repo", required=True, help="owner/name that commit came from, from the event")
    p.add_argument("--head-branch", required=True, help="the branch that commit is on, from the event")
    p.add_argument("--run-url", help="the recording run, linked from the comment")
    p.add_argument("--artifact-url", help="the recording's artifact, linked when the files can't be posted")
    p.add_argument("--conclusion", help="the recording run's result, from the event")
    p.add_argument("--yes", action="store_true", help="write to GitHub from outside GitHub Actions")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "check":
            body = Path(args.body_file).read_text(encoding="utf-8")
            files = _read_lines(args.files_from) if args.files_from else []
            problems = check_pr(body, files)
            if problems:
                print("The PR doesn't meet the repo's PR rule:\n- " + "\n- ".join(problems), file=sys.stderr)
                return 1
            print("PR rule: OK.")
            return 0
        if args.cmd == "specs":
            print("\n".join(walkthrough_specs(_read_lines(args.files_from))))
            return 0
        if args.cmd == "check-command":
            return _check_command(args.hook)
        if args.cmd == "prepare":
            return prepare(args)
        return publish(args)
    except EvidenceError as e:
        print(f"pr_evidence: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
