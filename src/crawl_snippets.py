"""Short, query-centered previews for search results."""

import re


EMAIL = re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b")
PHONE = re.compile(r"(?<!\w)\+?\d(?:[ ().-]*\d){8,14}(?!\w)")


def snippet(text, query, size=160):
    text = " ".join((text or "").split())
    text = PHONE.sub("[phone]", EMAIL.sub("[email]", text))
    words = re.findall(r"[^\W_]+", query)
    pattern = "|".join(re.escape(word) for word in words)
    match = re.search(rf"\b(?:{pattern})\b", text, flags=re.IGNORECASE) if pattern else None
    start = max(0, match.start() - size // 3) if match else 0
    end = start + size
    return ("…" if start else "") + text[start:end].strip() + ("…" if end < len(text) else "")
