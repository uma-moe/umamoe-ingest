"""Writes src/ingest/run_check/skill-grades.json from the game's master data.

Run it when the game gets new skills: python scripts/skill-grades.py <path to master.mdb>
"""

import json
import sqlite3
import sys
from pathlib import Path

TARGET = Path(__file__).parent.parent / "src/ingest/run_check/skill-grades.json"
# Turf (501) and dirt (502) are left out. Their aptitude does not change the rating of a skill.
ROLES = {
    201: "sprint", 202: "mile", 203: "medium", 204: "long",
    101: "front", 102: "pace", 103: "late", 104: "end",
}
UNIQUE_RARITIES = (3, 4, 5)


def read_grades(master):
    grades = {}
    for skill_id, rarity, grade, tag_id in master.execute(
        "SELECT id, rarity, grade_value, tag_id FROM skill_data"
    ):
        tags = {int(tag) for tag in (tag_id or "").split("/") if tag}
        roles = "/".join(role for tag, role in ROLES.items() if tag in tags)
        grades[str(skill_id)] = {
            "g": grade,
            **({"r": roles} if roles else {}),
            **({"u": 1} if rarity in UNIQUE_RARITIES else {}),
        }
    return grades


with sqlite3.connect(f"{Path(sys.argv[1]).resolve().as_uri()}?mode=ro", uri=True) as master:
    grades = read_grades(master)
TARGET.write_text(json.dumps(grades, separators=(",", ":"), sort_keys=True), encoding="utf-8")
print(f"{len(grades)} skills")
