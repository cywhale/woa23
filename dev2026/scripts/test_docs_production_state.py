#!/usr/bin/env python3
"""Checks that the status documents describe the production API as it is since 2026-09-04.

Local files only: no network, no host. Standard library only.

    python3 dev2026/scripts/test_docs_production_state.py

WOA23_DOCS_ROOT points the checks at another tree, so they can be shown to fail on older documents.
"""
import hashlib
import os
import pathlib
import re
import unittest

ROOT = pathlib.Path(os.environ.get("WOA23_DOCS_ROOT") or pathlib.Path(__file__).resolve().parents[2])
CHANGELOG = "change_log.md"
ROADMAP = "dev2026/specs/ROADMAP.md"
REVIEWER = "dev2026/CODEX_REVIEWER.md"
README = "dev2026/README.md"
AGENTS = "AGENTS.md"
DOCS = (CHANGELOG, ROADMAP, REVIEWER, README, AGENTS)
CUTOVER = "2026-09-04"
API_VERSION = "1.1.0"
OLD_BRANCH = "perf/2026-s1-remove-dask"
# The published v0.2.0 entry, from its heading to the next entry or the end of the file.
V020_SHA256 = "23294a3f2aeda310a5b8b24ba220e299889d54800b23d9af4dbaeb6e62f5d6bf"

# Claims the evidence does not support. Each pattern is matched against single sentences.
UNSUPPORTED = (
    (r"\bzero[- ]downtime\b", "downtime was not measured"),
    (r"\breboot[- ](?:durable|safe)\b", "reboot recovery was not tested"),
    (r"\b(?:production|the API|the service) is (?:now )?(?:\S+ )?faster\b", "no like-for-like baseline"),
    (r"\b(?:rollback|rolling back) (?:is|was) (?:safe|verified|tested|ready)\b", "rollback was not exercised"),
    (r"\b(?:byte-)?equivalen(?:t|ce)\b.{0,40}\b(?:proven|proved|confirmed)\b", "equivalence was not established"),
    (r"\bproduction (?:code|source) is not (?:on|in|published on) GitHub\b", "the source is on main"),
    (r"\b(?:no|without any) (?:external )?side[- ]effects?\b", "the 2026-12-22 check sent GET requests"),
    (r"\bcontinuously (?:verified|monitored)\b", "the comparison is one point in time"),
)
# Shared-host material that belongs to other projects, not to this repository.
OUT_OF_SCOPE = ("DASK_TLS_RUNBOOK", "dask_ecosystem", ".config/dask", "/home/odbadmin/python/conf")


def read(rel):
    path = ROOT / rel
    return path.read_text(encoding="utf-8") if path.exists() else ""


def flat(text):
    """One line, without quote markers, so a phrase is found across line breaks."""
    return re.sub(r"\s+", " ", re.sub(r"(?m)^\s*>\s?", "", text))


def section(text, heading):
    start = text.index(heading)
    level = len(heading) - len(heading.lstrip("#"))
    end = re.search(r"(?m)^#{1,%d} " % level, text[start + len(heading):])
    return text[start:] if end is None else text[start:start + len(heading) + end.start()]


def slugs(text):
    out = set()
    for line in re.sub(r"(?ms)^```.*?^```", "", text).splitlines():
        m = re.match(r"#{1,6}\s+(.*?)\s*#*$", line)
        if m:
            title = re.sub(r"\[([^]]*)\]\([^)]*\)", r"\1", m.group(1)).replace("`", "").replace("*", "")
            out.add(re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-"))
    return out


class ChangeLog(unittest.TestCase):
    def test_api_entry_is_dated_and_in_order(self):
        text = read(CHANGELOG)
        heads = re.findall(r"(?m)^#### (.*)$", text)
        api = [h for h in heads if h.startswith("API ")]
        self.assertEqual(len(api), 1, heads)
        self.assertIn("API %s production deployment (%s" % (API_VERSION, CUTOVER), api[0])
        self.assertIn("no repo version assigned", api[0])
        i = heads.index(api[0])
        self.assertTrue(heads[i - 1].startswith("v0.1.3 "))
        self.assertTrue(heads[i + 1].startswith("v0.2.0 "))
        body = text[text.index(api[0]):text.index("#### v0.2.0 ")]
        for phrase in ("remove the Dask client", "row order", "header-only CSV instead of 400",
                       "no speed-up over the previous production version is claimed"):
            self.assertIn(phrase, body)

    def test_v020_entry_is_unchanged(self):
        text = read(CHANGELOG)
        entry = re.split(r"(?m)^(?=#### )", text[text.index("#### v0.2.0 "):])[1]
        self.assertEqual(hashlib.sha256(entry.encode()).hexdigest(), V020_SHA256)


class Versions(unittest.TestCase):
    def test_documented_api_version_is_the_source_version(self):
        self.assertIn('version="%s"' % API_VERSION, read("dev2026/api/app.py"))
        for rel in (CHANGELOG, ROADMAP, REVIEWER, README):
            self.assertIn(API_VERSION, read(rel), rel)

    def test_the_two_series_are_not_mixed(self):
        for rel in DOCS:
            text = flat(read(rel))
            self.assertNotRegex(text, r"\bv1\.1\.0\b", rel)
            self.assertNotRegex(text, r"(?i)\brepo(?:sitory)? (?:version|milestone) v?1\.1\.0", rel)
            self.assertNotRegex(text, r"(?i)\bAPI (?:version )?v?0\.\d", rel)


class Roadmap(unittest.TestCase):
    # Historical passages that are kept. Each must be followed by a dated correction before the
    # distance given (characters), so a reader who lands on it is told that it is out of date.
    PASSAGES = (
        ("offline, under `dev2026/deploy/`, not installed", 900),
        ("**Work happens on `%s`; `main` stays clean.**" % OLD_BRANCH, 300),
        ("The app installs a distributed Dask client", 500),
        ("characterization, PM2 / deployment validation, B1–B5, B7, cutover", 250),
        ("**nothing below is closed by it**", 250),
        ("contract decision MADE 2026-08-19; implementation planned, not implemented", 250),
        ("the empty-CSV change of spec 006", 300),
        ("### S6 — Cutover", 250),
        ("Sketch only. To be broken into steps after phase 1.", 300),
    )

    def test_revision_comes_first(self):
        text = read(ROADMAP)
        self.assertIn("## Status revision (2026-12-22)", text)
        self.assertEqual(re.findall(r"(?m)^## (.*)$", text)[0], "Status revision (2026-12-22)")

    def test_revision_states_the_current_facts(self):
        rev = flat(section(read(ROADMAP), "## Status revision (2026-12-22)"))
        for phrase in (CUTOVER, "without a Dask client", "is not itself published on GitHub",
                       "is what PR #2 copied", "not a Git repository", "one point in time",
                       "Merging to `main` does not deploy anything", "No speed-up is claimed",
                       "The rollback path was not exercised"):
            self.assertIn(phrase, rev)

    def test_every_kept_passage_is_corrected_nearby(self):
        text = flat(read(ROADMAP))
        for phrase, distance in self.PASSAGES:
            with self.subTest(phrase=phrase):
                self.assertEqual(text.count(phrase), 1)
                at = text.index(phrase)
                self.assertIn("Correction 2026-12-22", text[at:at + len(phrase) + distance])


class Reviewer(unittest.TestCase):
    def rules(self):
        return flat(section(read(REVIEWER), "## Rules of engagement"))

    def test_branch_rule(self):
        self.assertNotIn(OLD_BRANCH, self.rules())
        self.assertIn("Work starts from the current GitHub `main`", self.rules())
        # The old name survives only in the dated amendment log.
        for line in read(REVIEWER).splitlines():
            if OLD_BRANCH in line:
                self.assertTrue(line.startswith("| 2026-08-05 |"), line)

    def test_dask_is_not_described_as_current_production(self):
        text = read(REVIEWER)
        row = [l for l in text.splitlines() if l.startswith("| **A** |")][0]
        self.assertIn("without Dask", row)
        facts = flat(section(text, "## Established facts"))
        self.assertLess(facts.index("before the 2026-09-04 cutover"), facts.index("### 1."))
        self.assertNotIn("`--reload` **is** live", facts)

    def test_hard_rules_are_still_there(self):
        for phrase in ("Do not generate load against production", "needs explicit PI authorisation",
                       "Disk and data cleanup is the PI's call", "are read-only",
                       "`.claude/` is not version-controlled"):
            self.assertIn(phrase, self.rules())


class Dev2026Readme(unittest.TestCase):
    def test_production_role(self):
        text = flat(read(README))
        self.assertNotRegex(text, r"Nothing in here modifies[^.]*production")
        self.assertIn("source of the production Web API", text)
        for name in ("| **Source** |", "| **Deployment** |", "| **API version** |", "| **Repo version** |"):
            self.assertIn(name, text)


class AllDocs(unittest.TestCase):
    def test_files_exist_and_are_plain_markdown(self):
        for rel in DOCS:
            text = read(rel)
            self.assertTrue(text.endswith("\n"), rel)
            self.assertNotIn("\\n", text, rel)
            self.assertEqual(len(re.findall(r"(?m)^```", text)) % 2, 0, rel)
            self.assertEqual([l for l in text.splitlines() if l != l.rstrip()], [], rel)

    def test_relative_links_and_anchors(self):
        checked = 0
        for rel in DOCS:
            for target in re.findall(r"\]\(([^)\s]+)\)", read(rel)):
                if re.match(r"[a-z]+:", target):
                    continue
                path, _, anchor = target.partition("#")
                file = ((ROOT / rel).parent / path).resolve() if path else (ROOT / rel).resolve()
                self.assertTrue(file.exists(), "%s -> %s" % (rel, target))
                if anchor:
                    self.assertIn(anchor, slugs(file.read_text(encoding="utf-8")), "%s -> %s" % (rel, target))
                checked += 1
        self.assertGreater(checked, 30)

    def test_no_unsupported_claims(self):
        for rel in DOCS:
            for sentence in re.split(r"(?<=[.!?])\s|\|", flat(read(rel))):
                for pattern, why in UNSUPPORTED:
                    self.assertNotRegex(sentence, "(?i)" + pattern, "%s: %s" % (rel, why))

    def test_rollback_is_only_an_unverified_candidate(self):
        # The guidance files must not suggest that the previous application can simply be restored.
        for rel, count in ((AGENTS, 1), (REVIEWER, 2)):
            text = flat(read(rel)).replace("**", "")
            self.assertEqual(text.count("unverified rollback candidate"), count, rel)
            self.assertEqual(len(re.findall(r"(?i)\brollback\b", text)), count, rel)
            self.assertRegex(text, r"(?:has not been|is not) confirmed", rel)

    def test_other_projects_stay_out(self):
        for rel in DOCS:
            for name in OUT_OF_SCOPE:
                self.assertNotIn(name, read(rel), rel)


if __name__ == "__main__":
    unittest.main()
