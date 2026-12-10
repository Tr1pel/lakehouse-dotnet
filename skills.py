import json
import re
from pathlib import Path

TECH = r"(?<![a-z0-9_])(?:c\s*#|c[ -]?sharp|(?:asp)?\.net|dot[ -]?net)(?![a-z0-9_])"
ROLE = r"developer|develop(?:ment|ing)|engineer|programmer|développeur|desarrollador|разработчик|программист"
NOT_ROLE = r"\b(?:recruiter|instructor|adjunct|faculty|trainer|test engineer|qa engineer|qa analyst)\b"
TITLE_TECH, TITLE_ROLE, EXCLUDED = (re.compile(x, re.I) for x in (TECH, ROLE, NOT_ROLE))
STATE_CODES = "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split()
SKILLS = json.loads(Path(__file__).with_name("skill_patterns.json").read_text(encoding="utf-8"))
