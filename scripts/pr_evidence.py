#!/usr/bin/env python3
"""PR evidence: the repo's PR rule, walkthrough video publishing, Dropbox sign-in.

The rule (.github/pull_request_template.md has the sections to fill in):

- Every PR body has an ``## Evidence`` and a ``## Devil's advocate`` section
  with something in them beyond the template's comments and placeholders.
- A PR that changes the dashboard's source also adds or changes a walkthrough
  spec in ``resurrector/dashboard/app/e2e/walkthrough/``, or says why not with
  a line in its Evidence section: ``Walkthrough: none, because <reason>``.

CI checks the rule on every PR event, body edits included
(.github/workflows/pr-evidence.yml), and runs the walkthrough specs a PR
changes with video on, posting the videos as one PR comment that each push
updates (.github/workflows/pr-walkthrough.yml). With Dropbox configured
(``dropbox-login``) the comment shows a GIF and links the mp4; without it, it
links the run's artifact.

Standard library only: CI runs it before installing anything, and a local
pre-PR hook runs it with whatever python3 is on PATH.

Commands:
  check          the rule, on a PR body and its changed files
  specs          the walkthrough specs a PR changes, as Playwright arguments
  check-command  the body half of the rule, on a shell command that may create a PR
  publish        webm to mp4 + GIF, upload to Dropbox if configured, post the comment
  dropbox-login  one-time sign-in; stores the refresh token as a repo secret through gh
"""
from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import json
import os
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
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

# Dropbox caps a single upload request at 150 MB; walkthrough clips are a few MB.
DROPBOX_UPLOAD_LIMIT = 150 * 1024 * 1024
# GitHub serves PR images through its image proxy; open-source camo's default
# limit is 5 MB, so a bigger GIF is dropped from the comment (the mp4 stays).
GIF_MAX_BYTES = 5 * 1024 * 1024
GIF_STEPS = ((800, 6), (560, 4))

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
    return heading.strip().replace("’", "'").casefold()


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
    """H.264 + faststart, which browsers and Dropbox's player stream without a download."""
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


# ----------------------------------------------------------------- Dropbox

_TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
_AUTHORIZE_URL = "https://www.dropbox.com/oauth2/authorize"
_API = "https://api.dropboxapi.com/2"
_CONTENT = "https://content.dropboxapi.com/2"


def _http(url: str, data: bytes | None, headers: dict[str, str]) -> dict:
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")
        try:
            parsed = json.loads(detail)
        except ValueError:
            parsed = None
        err = EvidenceError(f"Dropbox refused {urllib.parse.urlsplit(url).path} ({e.code}): {detail[:300]}")
        err.status = e.code  # type: ignore[attr-defined]
        err.payload = parsed  # type: ignore[attr-defined]
        raise err from None
    except urllib.error.URLError as e:
        raise EvidenceError(f"Can't reach Dropbox ({url}): {e.reason}") from None
    return json.loads(raw) if raw else {}


def raw_url(shared: str) -> str:
    """A Dropbox share link that serves the file itself (``raw=1``), keeping ``rlkey``."""
    parts = urllib.parse.urlsplit(shared)
    query = [(k, v) for k, v in urllib.parse.parse_qsl(parts.query) if k not in ("dl", "raw")]
    query.append(("raw", "1"))
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


@dataclass
class Dropbox:
    """An app-folder Dropbox app: every path is under ``/Apps/<app>/`` on the user's side."""

    app_key: str
    refresh_token: str
    _access: str | None = None

    @classmethod
    def from_env(cls) -> Dropbox | None:
        key, token = os.environ.get("DROPBOX_APP_KEY"), os.environ.get("DROPBOX_REFRESH_TOKEN")
        return cls(key, token) if key and token else None

    def _token(self) -> str:
        if not self._access:
            form = urllib.parse.urlencode({"grant_type": "refresh_token", "refresh_token": self.refresh_token,
                                           "client_id": self.app_key}).encode()
            got = _http(_TOKEN_URL, form, {"Content-Type": "application/x-www-form-urlencoded"})
            self._access = got["access_token"]
        return self._access

    def _call(self, endpoint: str, args: dict) -> dict:
        return _http(f"{_API}/{endpoint}", json.dumps(args).encode(),
                     {"Authorization": f"Bearer {self._token()}", "Content-Type": "application/json"})

    def upload(self, local: Path, remote: str) -> dict:
        size = local.stat().st_size
        if size > DROPBOX_UPLOAD_LIMIT:
            raise EvidenceError(f"{local.name} is {size // 2**20} MB; one Dropbox upload takes at most 150 MB.")
        arg = json.dumps({"path": remote, "mode": "overwrite", "mute": True})
        return _http(f"{_CONTENT}/files/upload", local.read_bytes(),
                     {"Authorization": f"Bearer {self._token()}", "Content-Type": "application/octet-stream",
                      "Dropbox-API-Arg": arg})

    def share(self, remote: str) -> str:
        """A share link for ``remote``; reuses the link if the file already has one."""
        try:
            return self._call("sharing/create_shared_link_with_settings", {"path": remote})["url"]
        except EvidenceError as e:
            if getattr(e, "status", None) != 409 or "shared_link_already_exists" not in str(e):
                raise
            payload = getattr(e, "payload", None) or {}
        existing = (payload.get("error", {}).get("shared_link_already_exists", {})
                    .get("metadata", {}).get("url"))
        if existing:
            return existing
        links = self._call("sharing/list_shared_links", {"path": remote, "direct_only": True}).get("links", [])
        if not links:
            raise EvidenceError(f"Dropbox says {remote} has a share link but lists none.")
        return links[0]["url"]


# ------------------------------------------------------------------ publish

@dataclass
class Clip:
    stem: str
    spec: str
    title: str
    status: str
    webm: Path
    retry: int = 0
    mp4_url: str | None = None
    gif_url: str | None = None
    error: str | None = None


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
                          webm, retry=int(meta.get("retry") or 0)))
    return clips


def _status(c: Clip) -> str:
    if c.status == "passed" and c.retry:
        return f"**FLAKY**: passed on retry {c.retry}"
    return "passed" if c.status == "passed" else f"**{c.status.upper()}**"


def render_comment(clips: list[Clip], sha: str, artifact_url: str | None, run_url: str | None,
                   dropbox: str, notes: list[str]) -> str:
    """The PR comment. ``dropbox`` is "used", "missing" (no secrets) or "failed"."""
    lines = [COMMENT_MARKER, f"### Walkthrough videos for {sha[:7]}", ""]
    if not clips:
        lines.append("No walkthrough video was recorded.")
    for c in clips:
        lines.append(f"**{c.title}** (`{c.spec}`): {_status(c)}")
        if c.gif_url:
            lines.append(f"![{c.title}]({c.gif_url})")
        if c.mp4_url:
            lines.append(f"[Full video (mp4)]({c.mp4_url})")
        if c.error:
            lines.append(f"Couldn't convert this clip: {c.error}")
        lines.append("")
    where = f"[run artifact]({artifact_url})" if artifact_url else (f"[run]({run_url})" if run_url else "run artifact")
    if dropbox == "used":
        lines.append(f"Raw webm files are in the {where}.")
    elif dropbox == "missing":
        lines.append(f"Dropbox isn't configured for this repo, so the videos are in the {where} (webm, GitHub sign-in needed).")
    else:
        lines.append(f"The videos are in the {where} (webm, GitHub sign-in needed).")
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


def post_comment(repo: str, pr: int, body: str, gh=_gh) -> str:
    """Create the evidence comment, or update the one this bot posted before.

    A comment someone else posted with the marker is left alone: updating it
    would hand them the evidence to edit, and GitHub refuses it anyway.
    """
    listing = gh(["api", f"repos/{repo}/issues/{pr}/comments", "--paginate", "--jq",
                  '.[] | {id: .id, login: .user.login, head: ((.body // "")[0:80])} | @json'])
    ours = [c for c in (json.loads(line) for line in listing.splitlines() if line.strip()) if _ours(c)]
    if ours:
        gh(["api", "-X", "PATCH", f"repos/{repo}/issues/comments/{ours[0]['id']}", "--input", "-"], {"body": body})
        return "updated"
    gh(["api", "-X", "POST", f"repos/{repo}/issues/{pr}/comments", "--input", "-"], {"body": body})
    return "posted"


def publish(args: argparse.Namespace) -> int:
    videos = Path(args.videos)
    specs = _read_lines(args.specs_from) if args.specs_from else None
    notes: list[str] = []
    clips = collect(videos, specs, notes) if videos.is_dir() else []
    box = Dropbox.from_env()
    dropbox_state = "used" if box else "missing"
    out = videos / "converted"
    out.mkdir(parents=True, exist_ok=True)
    for c in clips:
        # One bad clip (a run killed mid-recording) mustn't cost the others their video.
        try:
            mp4 = to_mp4(c.webm, out / f"{c.stem}.mp4")
            gif = to_gif(c.webm, out / f"{c.stem}.gif")
        except EvidenceError as e:
            c.error = str(e)
            continue
        if gif is None:
            notes.append(f"{c.title}: the GIF preview was over {GIF_MAX_BYTES // 2**20} MB, so only the mp4 is linked.")
        if box:
            base = f"/pr-{args.pr}/{args.sha[:12]}"
            try:
                box.upload(mp4, f"{base}/{mp4.name}")
                c.mp4_url = box.share(f"{base}/{mp4.name}")
                if gif:
                    box.upload(gif, f"{base}/{gif.name}")
                    c.gif_url = raw_url(box.share(f"{base}/{gif.name}"))
            except EvidenceError as e:
                # Dropbox being down or the token revoked isn't the PR's fault:
                # fall back to the artifact link and say why.
                notes.append(f"Dropbox upload failed, so the videos are only in the run artifact: {e}")
                box, dropbox_state = None, "failed"
                for done in clips:
                    done.mp4_url = done.gif_url = None
    body = render_comment(clips, args.sha, args.artifact_url, args.run_url, dropbox_state, notes)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(body.replace(COMMENT_MARKER, "") + "\n")
    if args.repo and args.pr:
        try:
            print(f"Evidence comment {post_comment(args.repo, args.pr, body)} on #{args.pr}.")
        except EvidenceError as e:
            # Fork PRs get a read-only token; the job summary still has the comment.
            print(f"Couldn't comment on the PR ({e}). The comment is in the job summary.", file=sys.stderr)
    else:
        print(body)
    return 0


# ----------------------------------------------------------- dropbox-login

def _pkce() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)[:128]
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return verifier, challenge


def dropbox_login(args: argparse.Namespace) -> int:
    """PKCE sign-in, so no app secret is needed; the token goes straight to gh."""
    verifier, challenge = _pkce()
    url = _AUTHORIZE_URL + "?" + urllib.parse.urlencode({
        "client_id": args.app_key, "response_type": "code", "token_access_type": "offline",
        "code_challenge": challenge, "code_challenge_method": "S256"})
    print("1. Open this link, sign in to Dropbox and allow the app:\n\n   " + url + "\n")
    code = getpass.getpass("2. Paste the code Dropbox shows (input is hidden): ").strip()
    if not code:
        raise EvidenceError("No code pasted; nothing was saved.")
    got = _http(_TOKEN_URL, urllib.parse.urlencode({
        "code": code, "grant_type": "authorization_code", "code_verifier": verifier,
        "client_id": args.app_key}).encode(), {"Content-Type": "application/x-www-form-urlencoded"})
    refresh = got.get("refresh_token")
    if not refresh:
        raise EvidenceError("Dropbox returned no refresh token; check the app allows offline access.")
    box = Dropbox(args.app_key, refresh, got.get("access_token"))
    probe = Path(os.environ.get("TMPDIR", "/tmp")) / "rr-evidence-check.txt"
    probe.write_text("rosbag-resurrector PR evidence: Dropbox sign-in check\n")
    try:
        meta = box.upload(probe, "/setup-check.txt")
        box.share("/setup-check.txt")
    finally:
        probe.unlink(missing_ok=True)
    print(f"3. Upload and share link work: the app wrote {meta.get('path_display', '/setup-check.txt')} "
          "inside its own app folder.")
    if args.no_secrets:
        print("--no-secrets: not storing anything. Run again without it to set the repo secrets.")
        return 0
    repo = ["--repo", args.repo] if args.repo else []
    for name, value in (("DROPBOX_APP_KEY", args.app_key), ("DROPBOX_REFRESH_TOKEN", refresh)):
        proc = subprocess.run(["gh", "secret", "set", name, *repo], input=value, capture_output=True, text=True)
        if proc.returncode != 0:
            raise EvidenceError(f"gh secret set {name} failed: {proc.stderr.strip()}")
    print("4. Set repo secrets DROPBOX_APP_KEY and DROPBOX_REFRESH_TOKEN. The token was never printed.")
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

    p = sub.add_parser("publish", help="convert, upload and post the walkthrough videos")
    p.add_argument("--videos", required=True, help="the folder the walkthrough fixture saved clips to")
    p.add_argument("--specs-from", help="walkthrough spec paths this PR changed, one per line")
    p.add_argument("--sha", required=True)
    p.add_argument("--pr", type=int)
    p.add_argument("--repo")
    p.add_argument("--run-url")
    p.add_argument("--artifact-url")

    p = sub.add_parser("dropbox-login", help="one-time Dropbox sign-in; sets the repo secrets through gh")
    p.add_argument("--app-key", required=True, help="the app key from dropbox.com/developers")
    p.add_argument("--repo", help="owner/name; defaults to gh's current repo")
    p.add_argument("--no-secrets", action="store_true", help="check the sign-in only; store nothing")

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
        if args.cmd == "publish":
            return publish(args)
        return dropbox_login(args)
    except EvidenceError as e:
        print(f"pr_evidence: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
