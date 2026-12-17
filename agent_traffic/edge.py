"""Optional first-party adapter. Never retain raw user agent or referrer.
Publisher verification here is a trusted caller assertion, not cryptographic verification.
"""
from urllib.parse import urlsplit
from .models import Actor

AI_REFERRERS = {"chatgpt.com","claude.ai","gemini.google.com","perplexity.ai","www.perplexity.ai"}
CRAWLER_MARKERS = ("gptbot", "claudebot", "google-extended", "perplexitybot")


def classify(user_agent="", referrer="", *, verified_personal_agent=False, declared_personal_agent=False):
    if verified_personal_agent:
        return Actor.personal_agent, "publisher_verified"
    if declared_personal_agent:
        return Actor.personal_agent, "declared"
    if any(x in user_agent.lower() for x in CRAWLER_MARKERS):
        return Actor.crawler, "heuristic"
    try:
        host = urlsplit(referrer).hostname
    except ValueError:
        host = None
    if host in AI_REFERRERS:
        return Actor.ai_referral, "referrer"
    return Actor.unknown, "unknown"
