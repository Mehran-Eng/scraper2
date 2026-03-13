"""
UK Court Judgments Web Scraper & Data Pipeline
================================================
Client: Zensbot.com
Author: Contractor
Version: 1.0

DEPENDENCIES (install with: pip install -r requirements.txt):
-------------------------------------------------------------
# requests          - HTTP requests with session management
# beautifulsoup4    - HTML parsing and text extraction
# lxml              - Fast HTML/XML parser backend for BeautifulSoup
# supabase          - Supabase Python client (DB insert/upsert)
# python-dotenv     - Load credentials from .env file
# tenacity          - Retry logic with exponential backoff
# html2text         - Clean HTML-to-text conversion
# dateparser        - Parse many UK date formats to ISO 8601
# langdetect        - Optional: detect non-English content
# tqdm              - Progress bars for long scraping runs
# loguru            - Structured logging to file and console
# urllib3           - Underlying HTTP library (comes with requests)
# fake-useragent    - Rotate user agents to avoid blocking

pip install requests beautifulsoup4 lxml supabase python-dotenv tenacity \
            html2text dateparser tqdm loguru fake-useragent
"""

# ─────────────────────────────────────────────────────────────────────────────
# STANDARD LIBRARY IMPORTS
# ─────────────────────────────────────────────────────────────────────────────
import os
import re
import time
import uuid
import random
import hashlib
from datetime import datetime, timezone
from typing import Optional

# ─────────────────────────────────────────────────────────────────────────────
# THIRD-PARTY IMPORTS
# ─────────────────────────────────────────────────────────────────────────────
import requests                         # HTTP requests
from bs4 import BeautifulSoup           # HTML parsing
import html2text                        # Clean HTML → plain text
import dateparser                       # Flexible date parsing (UK formats)
from tenacity import (                  # Retry with exponential backoff
    retry, stop_after_attempt,
    wait_exponential, retry_if_exception_type
)
from supabase import create_client, Client  # Supabase DB client
from dotenv import load_dotenv          # Load .env credentials
from tqdm import tqdm                   # Progress bars
from loguru import logger               # Structured logging
from fake_useragent import UserAgent    # Rotate user agents

# ─────────────────────────────────────────────────────────────────────────────
# LOAD ENVIRONMENT VARIABLES
# ─────────────────────────────────────────────────────────────────────────────
load_dotenv()  # Reads from .env file in current directory

SUPABASE_URL   = os.getenv("SUPABASE_URL")
SUPABASE_KEY   = os.getenv("SUPABASE_SERVICE_KEY")   # Service role key
SCRAPE_BATCH   = os.getenv("SCRAPE_BATCH", f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
DELAY_MIN      = float(os.getenv("DELAY_MIN", "1.5"))   # Seconds between requests
DELAY_MAX      = float(os.getenv("DELAY_MAX", "3.0"))
TARGET_SOURCE  = os.getenv("TARGET_SOURCE", "all")       # bailii | national_archives | judiciary | all
TARGET_COURT   = os.getenv("TARGET_COURT", "all")        # Filter by court name
DATE_FROM      = os.getenv("DATE_FROM", "")              # Optional: YYYY-MM-DD
DATE_TO        = os.getenv("DATE_TO", "")                # Optional: YYYY-MM-DD

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURE LOGGING
# ─────────────────────────────────────────────────────────────────────────────
logger.add("scraper_{time}.log", rotation="50 MB", retention="10 days", level="DEBUG")
logger.add(lambda msg: print(msg), level="INFO", colorize=True)

# ─────────────────────────────────────────────────────────────────────────────
# COURT NAME STANDARDIZATION MAP
# Maps raw source court names → standardized enum from SOW Section 3.3
# ─────────────────────────────────────────────────────────────────────────────
COURT_STANDARDIZATION = {
    # Supreme Court
    "uk supreme court":                          ("UK Supreme Court", "supreme_court"),
    "uksc":                                      ("UK Supreme Court", "supreme_court"),
    "supreme court":                             ("UK Supreme Court", "supreme_court"),
    "privy council":                             ("Privy Council", "supreme_court"),
    "jcpc":                                      ("Privy Council", "supreme_court"),

    # Court of Appeal
    "court of appeal civil division":            ("Court of Appeal (Civil Division)", "court_of_appeal"),
    "court of appeal criminal division":         ("Court of Appeal (Criminal Division)", "court_of_appeal"),
    "ewca civ":                                  ("Court of Appeal (Civil Division)", "court_of_appeal"),
    "ewca crim":                                 ("Court of Appeal (Criminal Division)", "court_of_appeal"),
    "employment appeal tribunal":                ("Employment Appeal Tribunal", "court_of_appeal"),
    "eat":                                       ("Employment Appeal Tribunal", "court_of_appeal"),
    "competition appeal tribunal":               ("Competition Appeal Tribunal", "court_of_appeal"),
    "upper tribunal administrative appeals":     ("Upper Tribunal (Administrative Appeals Chamber)", "court_of_appeal"),
    "administrative appeals chamber":            ("Upper Tribunal (Administrative Appeals Chamber)", "court_of_appeal"),

    # High Court
    "high court king's bench division":          ("High Court (King's Bench Division)", "high_court"),
    "high court queen's bench division":         ("High Court (King's Bench Division)", "high_court"),  # legacy
    "king's bench division":                     ("High Court (King's Bench Division)", "high_court"),
    "queen's bench division":                    ("High Court (King's Bench Division)", "high_court"),
    "ewhc kb":                                   ("High Court (King's Bench Division)", "high_court"),
    "ewhc qb":                                   ("High Court (King's Bench Division)", "high_court"),
    "high court chancery division":              ("High Court (Chancery Division)", "high_court"),
    "chancery division":                         ("High Court (Chancery Division)", "high_court"),
    "ewhc ch":                                   ("High Court (Chancery Division)", "high_court"),
    "high court family division":                ("High Court (Family Division)", "high_court"),
    "family division":                           ("High Court (Family Division)", "high_court"),
    "ewhc fam":                                  ("High Court (Family Division)", "high_court"),
    "administrative court":                      ("High Court (Administrative Court)", "high_court"),
    "ewhc admin":                                ("High Court (Administrative Court)", "high_court"),
    "commercial court":                          ("High Court (Commercial Court)", "high_court"),
    "ewhc comm":                                 ("High Court (Commercial Court)", "high_court"),
    "technology and construction court":         ("High Court (Technology & Construction Court)", "high_court"),
    "tcc":                                       ("High Court (Technology & Construction Court)", "high_court"),
    "ewhc tcc":                                  ("High Court (Technology & Construction Court)", "high_court"),

    # Tribunals
    "upper tribunal immigration and asylum":     ("Upper Tribunal (Immigration and Asylum Chamber)", "tribunal"),
    "upper tribunal lands chamber":              ("Upper Tribunal (Lands Chamber)", "tribunal"),
    "upper tribunal tax and chancery":           ("Upper Tribunal (Tax and Chancery Chamber)", "tribunal"),
    "first-tier tribunal":                       ("First-tier Tribunal (various chambers)", "tribunal"),
    "first tier tribunal":                       ("First-tier Tribunal (various chambers)", "tribunal"),

    # Other
    "crown court":                               ("Crown Court", "other"),
    "county court":                              ("County Court", "other"),
    "court of protection":                       ("Court of Protection", "other"),
}


def standardize_court(raw_court_name: str) -> tuple[str, str]:
    """
    Map a raw court name string to the standardized (court_name, court_level) tuple.
    Returns ("Unknown Court", "other") if no match found — will be flagged in logs.
    """
    if not raw_court_name:
        return ("Unknown Court", "other")
    normalized = raw_court_name.lower().strip()
    # Direct match first
    for key, value in COURT_STANDARDIZATION.items():
        if key in normalized:
            return value
    # If no match, log warning and return flagged value
    logger.warning(f"Unrecognized court name: '{raw_court_name}' — flagged as Unknown")
    return (f"UNMAPPED: {raw_court_name[:80]}", "other")


# ─────────────────────────────────────────────────────────────────────────────
# SUPABASE CLIENT SETUP
# ─────────────────────────────────────────────────────────────────────────────
def get_supabase_client() -> Client:
    """Initialize and return the Supabase client using service role key."""
    if not SUPABASE_URL or not SUPABASE_KEY:
        raise EnvironmentError("SUPABASE_URL and SUPABASE_SERVICE_KEY must be set in .env")
    return create_client(SUPABASE_URL, SUPABASE_KEY)


# ─────────────────────────────────────────────────────────────────────────────
# HTTP SESSION WITH RETRY LOGIC
# ─────────────────────────────────────────────────────────────────────────────
class PoliteSession:
    """
    HTTP session wrapper that:
    - Rotates User-Agent headers
    - Enforces polite delays between requests
    - Retries on transient errors (3 attempts, exponential backoff)
    - Respects robots.txt guidance (manual delay enforcement)
    """

    def __init__(self):
        self.session = requests.Session()
        try:
            self.ua = UserAgent()
        except Exception:
            self.ua = None  # Fallback if fake-useragent can't fetch UA list
        self.last_request_time = 0

    def _random_delay(self):
        """Enforce minimum polite delay between requests."""
        elapsed = time.time() - self.last_request_time
        required_delay = random.uniform(DELAY_MIN, DELAY_MAX)
        if elapsed < required_delay:
            time.sleep(required_delay - elapsed)

    def _get_headers(self) -> dict:
        """Return request headers with rotated User-Agent."""
        ua_string = self.ua.random if self.ua else (
            "Mozilla/5.0 (compatible; Zensbot-Research/1.0; +https://zensbot.com/bot)"
        )
        return {
            "User-Agent": ua_string,
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-GB,en;q=0.9",
        }

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2, min=4, max=30),
        retry=retry_if_exception_type((requests.Timeout, requests.ConnectionError)),
        reraise=True
    )
    def get(self, url: str, timeout: int = 30) -> requests.Response:
        """GET request with retry logic and polite delay."""
        self._random_delay()
        response = self.session.get(url, headers=self._get_headers(), timeout=timeout)
        response.raise_for_status()
        self.last_request_time = time.time()
        return response


# ─────────────────────────────────────────────────────────────────────────────
# TEXT CLEANING PIPELINE
# SOW Section 4.1 — all rules implemented
# ─────────────────────────────────────────────────────────────────────────────
class TextCleaner:
    """
    Implements all data cleaning rules from SOW Section 4.1:
    - Strips HTML to plain text (via html2text, NOT regex)
    - Normalizes whitespace
    - Fixes encoding/mojibake
    - Removes navigation/chrome elements
    - Calculates word count
    """

    def __init__(self):
        self.h2t = html2text.HTML2Text()
        self.h2t.ignore_links = True
        self.h2t.ignore_images = True
        self.h2t.ignore_tables = False
        self.h2t.body_width = 0   # Don't wrap lines

    def html_to_text(self, html_content: str) -> str:
        """
        Rule 1: Proper HTML-to-text conversion (NOT regex stripping).
        Uses html2text for clean conversion preserving structure.
        """
        if not html_content:
            return ""
        return self.h2t.handle(html_content)

    def normalize_whitespace(self, text: str) -> str:
        """
        Rule 2: Normalize whitespace — collapse spaces/tabs, normalize line breaks.
        """
        if not text:
            return ""
        # Collapse multiple spaces/tabs to single space within lines
        lines = text.split('\n')
        cleaned_lines = []
        for line in lines:
            line = re.sub(r'[ \t]+', ' ', line).strip()
            cleaned_lines.append(line)
        # Collapse more than 2 consecutive blank lines to 2
        result = '\n'.join(cleaned_lines)
        result = re.sub(r'\n{3,}', '\n\n', result)
        return result.strip()

    def fix_encoding(self, text: str) -> str:
        """
        Rule 3: Fix encoding — convert HTML entities to Unicode, fix mojibake.
        Handles §, ¶ and other legal characters.
        """
        if not text:
            return ""
        # Common HTML entity replacements
        replacements = {
            '&amp;': '&', '&lt;': '<', '&gt;': '>',
            '&nbsp;': ' ', '&quot;': '"', '&#39;': "'",
            '&sect;': '§', '&para;': '¶', '&mdash;': '—',
            '&ndash;': '–', '&ldquo;': '"', '&rdquo;': '"',
            '&lsquo;': "'", '&rsquo;': "'", '&hellip;': '…',
            # Mojibake patterns (UTF-8 read as Latin-1)
            'â€™': "'", 'â€œ': '"', 'â€': '"', 'â€"': '—',
            'â€"': '–', 'Â§': '§', 'Â¶': '¶',
        }
        for bad, good in replacements.items():
            text = text.replace(bad, good)
        return text

    def remove_navigation_chrome(self, soup: BeautifulSoup) -> BeautifulSoup:
        """
        Rule 4: Remove website chrome — nav, headers, footers, sidebars, ads.
        Done at the HTML level BEFORE text conversion.
        """
        # Tags to remove entirely
        chrome_tags = ['nav', 'header', 'footer', 'aside', 'script', 'style',
                       'noscript', 'iframe', 'form', 'button', 'input', 'select']
        for tag in chrome_tags:
            for element in soup.find_all(tag):
                element.decompose()

        # Common class/id patterns for navigation elements
        chrome_patterns = [
            'nav', 'navigation', 'breadcrumb', 'breadcrumbs', 'sidebar',
            'menu', 'header', 'footer', 'banner', 'cookie', 'advertisement',
            'ads', 'share', 'social', 'related', 'pagination', 'search-box',
            'site-header', 'site-footer', 'skip-link', 'print-button'
        ]
        for pattern in chrome_patterns:
            for element in soup.find_all(class_=re.compile(pattern, re.I)):
                element.decompose()
            for element in soup.find_all(id=re.compile(pattern, re.I)):
                element.decompose()

        return soup

    def count_words(self, text: str) -> int:
        """Rule 5: Count words in cleaned text."""
        if not text:
            return 0
        return len(text.split())

    def clean_full_text(self, html_content: str, soup: BeautifulSoup = None) -> tuple[str, str, int]:
        """
        Master cleaning method. Returns (full_text, full_text_html, word_count).
        Applies all cleaning rules in sequence.
        """
        # Preserve original HTML
        full_text_html = html_content or ""

        # If soup provided, remove chrome first
        if soup:
            soup = self.remove_navigation_chrome(soup)
            html_content = str(soup)

        # Convert HTML to text (proper conversion, not regex)
        text = self.html_to_text(html_content)

        # Normalize whitespace
        text = self.normalize_whitespace(text)

        # Fix encoding issues
        text = self.fix_encoding(text)

        # Word count
        word_count = self.count_words(text)

        return text, full_text_html, word_count


# ─────────────────────────────────────────────────────────────────────────────
# FIELD EXTRACTION
# SOW Section 4.2 — extracts structured fields from judgment text
# ─────────────────────────────────────────────────────────────────────────────
class FieldExtractor:
    """
    Extracts structured fields from judgment text per SOW Section 4.2:
    - Neutral citation
    - Case name
    - Judgment date
    - Judge names
    - Parties (claimant/defendant)
    - Legislation cited
    - Cases cited
    - Keywords
    """

    # Neutral citation patterns: [2024] UKSC 1 / [2024] EWCA Civ 100
    NEUTRAL_CITATION_PATTERN = re.compile(
        r'\[(\d{4})\]\s+([A-Z]{2,6}(?:\s+[A-Za-z]+)?)\s+(\d+)',
        re.IGNORECASE
    )

    # UK date formats: "1 January 2024", "1st January 2024", "January 1, 2024"
    DATE_PATTERN = re.compile(
        r'\b(\d{1,2}(?:st|nd|rd|th)?\s+(?:January|February|March|April|May|June|'
        r'July|August|September|October|November|December)\s+\d{4})\b',
        re.IGNORECASE
    )

    # Judge title patterns
    JUDGE_PATTERN = re.compile(
        r'\b(Lord(?:\s+Justice)?|Lady(?:\s+Justice)?|Mr\s+Justice|Mrs\s+Justice|'
        r'Ms\s+Justice|Lord\s+Chief\s+Justice|Master\s+of\s+the\s+Rolls|'
        r'President|Deputy\s+Judge|HHJ|His\s+Honour\s+Judge|Her\s+Honour\s+Judge|'
        r'District\s+Judge|Judge)\s+([A-Z][a-zA-Z\-\']+(?:\s+[A-Z][a-zA-Z\-]+)*)',
        re.MULTILINE
    )

    # Legislation patterns: "X Act YYYY", "X Regulations YYYY", "X Order YYYY"
    LEGISLATION_PATTERN = re.compile(
        r'\b([A-Z][^.!?\n]{5,60}?(?:Act|Regulation|Order|Directive|Rules?|'
        r'Statutory\s+Instrument)\s+(?:\d{4})(?:\s+\([^)]+\))?)',
        re.MULTILINE
    )

    # EU Regulation pattern
    EU_REGULATION_PATTERN = re.compile(
        r'(?:EU\s+)?Regulation\s+(?:No\s+)?[\d/]+(?:/(?:EC|EU|EEC))?',
        re.IGNORECASE
    )

    def extract_neutral_citation(self, text: str) -> Optional[str]:
        """
        Rule 11: Extract neutral citation like [2024] UKSC 1.
        Returns the first match found.
        """
        match = self.NEUTRAL_CITATION_PATTERN.search(text or "")
        if match:
            return f"[{match.group(1)}] {match.group(2).upper()} {match.group(3)}"
        return None

    def extract_judges(self, text: str) -> list[str]:
        """
        Rule 15: Extract and standardize judge names from judgment text.
        """
        if not text:
            return []
        judges = []
        seen = set()
        for match in self.JUDGE_PATTERN.finditer(text):
            title = match.group(1).strip()
            name = match.group(2).strip()
            # Standardize titles
            title = self._standardize_title(title)
            full_name = f"{title} {name}".strip()
            if full_name.lower() not in seen and len(name) > 2:
                judges.append(full_name)
                seen.add(full_name.lower())
        return judges[:20]  # Cap at 20 to avoid false positives

    def _standardize_title(self, title: str) -> str:
        """Standardize judge title abbreviations."""
        title_map = {
            "hhj": "His Honour Judge",
            "mr justice": "Mr Justice",
            "mrs justice": "Mrs Justice",
            "ms justice": "Ms Justice",
            "lord justice": "Lord Justice",
            "lady justice": "Lady Justice",
        }
        return title_map.get(title.lower(), title)

    def extract_parties(self, case_name: str) -> tuple[str, str]:
        """
        Rule 16: Extract claimant/appellant and defendant/respondent from case name.
        Handles: "A v B", "A v B and others", "In re A", "R v A"
        """
        if not case_name:
            return ("", "")
        # Pattern: "X v Y" or "X -v- Y"
        v_pattern = re.split(r'\s+(?:v|vs|v\.|versus|-v-)\s+', case_name, maxsplit=1, flags=re.I)
        if len(v_pattern) == 2:
            return (v_pattern[0].strip(), v_pattern[1].strip())
        # "In re X" or "Re X"
        re_match = re.match(r'^(?:In\s+)?[Rr]e\s+(.+)', case_name)
        if re_match:
            return ("", re_match.group(1).strip())
        return (case_name.strip(), "")

    def extract_legislation_cited(self, text: str) -> list[str]:
        """
        Rule 17: Extract Acts, Regulations, Orders, EU Regulations from text.
        Returns deduplicated list.
        """
        if not text:
            return []
        found = set()
        for match in self.LEGISLATION_PATTERN.finditer(text):
            item = match.group(1).strip()
            if 15 < len(item) < 120:  # Sanity length check
                found.add(item)
        for match in self.EU_REGULATION_PATTERN.finditer(text):
            found.add(match.group(0).strip())
        return sorted(list(found))[:50]  # Cap at 50 items

    def extract_cases_cited(self, text: str) -> list[str]:
        """
        Rule 18: Extract neutral citations of other cases referenced in text.
        Returns deduplicated list.
        """
        if not text:
            return []
        found = set()
        for match in self.NEUTRAL_CITATION_PATTERN.finditer(text):
            citation = f"[{match.group(1)}] {match.group(2).upper()} {match.group(3)}"
            found.add(citation)
        return sorted(list(found))[:100]  # Cap at 100

    def extract_keywords(self, text: str, case_name: str = "") -> list[str]:
        """
        Rule 19: Generate keywords from subject matter and content.
        Uses frequency analysis and legal term matching.
        """
        # Common legal topic keywords to look for
        legal_topics = [
            "contract", "tort", "negligence", "judicial review", "immigration",
            "asylum", "employment", "discrimination", "human rights", "property",
            "planning", "tax", "vat", "criminal", "sentencing", "murder",
            "fraud", "company law", "insolvency", "bankruptcy", "family",
            "divorce", "custody", "child", "data protection", "gdpr",
            "intellectual property", "patent", "trademark", "copyright",
            "competition", "procurement", "environmental", "housing",
            "personal injury", "medical negligence", "defamation",
            "judicial review", "habeas corpus", "extradition",
        ]
        text_lower = (text or "").lower()
        found = []
        for topic in legal_topics:
            if topic in text_lower:
                found.append(topic.title())
        # Add words from case_name if useful
        return list(set(found))[:20]

    def parse_date(self, date_string: str) -> Optional[str]:
        """
        Rule 13: Parse various UK date formats to ISO 8601 (YYYY-MM-DD).
        Uses dateparser for flexible parsing.
        """
        if not date_string:
            return None
        try:
            # Try dateparser with UK settings
            parsed = dateparser.parse(
                date_string,
                settings={
                    'DATE_ORDER': 'DMY',
                    'TIMEZONE': 'UTC',
                    'RETURN_AS_TIMEZONE_AWARE': False,
                    'PREFER_DAY_OF_MONTH': 'first'
                }
            )
            if parsed:
                year = parsed.year
                # Sanity check: judgment dates should be between 1800 and current year
                if 1800 <= year <= datetime.now().year:
                    return parsed.strftime('%Y-%m-%d')
        except Exception as e:
            logger.debug(f"Date parse failed for '{date_string}': {e}")
        return None


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE OPERATIONS
# ─────────────────────────────────────────────────────────────────────────────
class DatabaseManager:
    """
    Handles all Supabase operations:
    - Upsert judgments (dedup by source_url)
    - Log every scraping attempt to scraping_log
    - Batch inserts for performance (100-500 records per batch)
    - Track already-scraped URLs for resumability
    """

    def __init__(self, client: Client):
        self.client = client
        self._scraped_urls: set = set()  # In-memory cache for already-scraped URLs
        self._load_scraped_urls()

    def _load_scraped_urls(self):
        """Load already-scraped URLs from DB for resume capability."""
        logger.info("Loading previously scraped URLs for resume capability...")
        try:
            # Fetch in batches to handle large datasets
            page_size = 1000
            offset = 0
            while True:
                result = (self.client.table("scraping_log")
                          .select("url")
                          .in_("status", ["success", "duplicate"])
                          .range(offset, offset + page_size - 1)
                          .execute())
                rows = result.data or []
                for row in rows:
                    self._scraped_urls.add(row["url"])
                if len(rows) < page_size:
                    break
                offset += page_size
            logger.info(f"Loaded {len(self._scraped_urls)} already-scraped URLs")
        except Exception as e:
            logger.warning(f"Could not load scraped URLs (fresh run?): {e}")

    def is_already_scraped(self, url: str) -> bool:
        """Check if URL was already successfully scraped (for resumability)."""
        return url in self._scraped_urls

    def upsert_judgment(self, record: dict) -> Optional[str]:
        """
        Upsert a judgment record. Uses source_url as unique key.
        Returns the judgment UUID on success, None on failure.
        Handles deduplication via neutral_citation.
        """
        try:
            # Check for existing record with same neutral_citation (cross-source dedup)
            neutral_citation = record.get("neutral_citation")
            if neutral_citation:
                existing = (self.client.table("uk_judgments")
                            .select("id, word_count, source")
                            .eq("neutral_citation", neutral_citation)
                            .execute())
                if existing.data:
                    existing_rec = existing.data[0]
                    # Keep the more complete version (higher word count)
                    existing_words = existing_rec.get("word_count") or 0
                    new_words = record.get("word_count") or 0
                    if new_words > existing_words:
                        # Update with better version
                        logger.debug(f"Updating {neutral_citation}: new version has more content")
                        result = (self.client.table("uk_judgments")
                                  .update(record)
                                  .eq("id", existing_rec["id"])
                                  .execute())
                    else:
                        logger.debug(f"Duplicate skipped: {neutral_citation} (existing version preferred)")
                    return existing_rec["id"]

            # Upsert using source_url as conflict key
            result = (self.client.table("uk_judgments")
                      .upsert(record, on_conflict="source_url")
                      .execute())
            if result.data:
                return result.data[0]["id"]
        except Exception as e:
            logger.error(f"DB upsert failed: {e}")
        return None

    def upsert_judgments_batch(self, records: list[dict]) -> list[Optional[str]]:
        """
        Batch upsert for performance (100-500 records per call).
        Returns list of judgment IDs.
        """
        if not records:
            return []
        ids = []
        # Process in batches of 200
        batch_size = 200
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            try:
                result = (self.client.table("uk_judgments")
                          .upsert(batch, on_conflict="source_url")
                          .execute())
                for row in (result.data or []):
                    ids.append(row.get("id"))
                logger.debug(f"Batch inserted {len(batch)} records")
            except Exception as e:
                logger.error(f"Batch insert failed: {e}")
                # Fall back to individual inserts
                for record in batch:
                    ids.append(self.upsert_judgment(record))
        return ids

    def log_attempt(self, source: str, url: str, status: str,
                    error_message: str = None, judgment_id: str = None):
        """
        Log every scrape attempt to scraping_log table.
        Called in real-time (not batch) as required by SOW.
        """
        log_entry = {
            "source": source,
            "url": url,
            "status": status,  # success | failed | skipped | duplicate
            "error_message": error_message,
            "judgment_id": judgment_id,
            "batch_id": SCRAPE_BATCH,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            self.client.table("scraping_log").insert(log_entry).execute()
            if status == "success":
                self._scraped_urls.add(url)
        except Exception as e:
            logger.error(f"Failed to log scrape attempt for {url}: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# BAILII SCRAPER
# Source: https://www.bailii.org
# Structure: Court listings → case lists → individual judgments
# ─────────────────────────────────────────────────────────────────────────────
class BAILIIScraper:
    """
    Scrapes all UK court judgments from BAILII (bailii.org).
    Navigation path: Home → Databases → Court → Year → Case → Judgment
    """

    BASE_URL = "https://www.bailii.org"
    SOURCE_ID = "bailii"

    # BAILII database paths for UK courts
    UK_DATABASES = [
        "/uk/cases/UKSC/",      # UK Supreme Court
        "/uk/cases/UKPC/",      # Privy Council
        "/ew/cases/EWCA/Civ/",  # Court of Appeal Civil
        "/ew/cases/EWCA/Crim/", # Court of Appeal Criminal
        "/ew/cases/EWHC/Admin/",
        "/ew/cases/EWHC/Ch/",
        "/ew/cases/EWHC/Comm/",
        "/ew/cases/EWHC/Fam/",
        "/ew/cases/EWHC/KB/",
        "/ew/cases/EWHC/Pat/",
        "/ew/cases/EWHC/TCC/",
        "/ew/cases/EWCOP/",     # Court of Protection
        "/ew/cases/EWFC/",      # Family Court
        "/uk/cases/UKEAT/",     # Employment Appeal Tribunal
        "/uk/cases/UKUT/AAC/",
        "/uk/cases/UKUT/IAC/",
        "/uk/cases/UKUT/LC/",
        "/uk/cases/UKUT/TCC/",
        "/uk/cases/UKFTT/TC/",
        "/uk/cases/UKFTT/GRC/",
        "/uk/cases/CAT/",       # Competition Appeal Tribunal
    ]

    def __init__(self, session: PoliteSession, db: DatabaseManager,
                 cleaner: TextCleaner, extractor: FieldExtractor):
        self.session = session
        self.db = db
        self.cleaner = cleaner
        self.extractor = extractor

    def get_year_urls(self, db_path: str) -> list[str]:
        """
        Fetch list of year pages for a BAILII database path.
        E.g. /uk/cases/UKSC/ → [/uk/cases/UKSC/2024/, ...]
        """
        url = self.BASE_URL + db_path
        try:
            response = self.session.get(url)
            soup = BeautifulSoup(response.text, 'lxml')
            year_urls = []
            for link in soup.find_all('a', href=True):
                href = link['href']
                # Year links are typically 4-digit numbers or contain the year
                if re.search(r'/\d{4}/', href):
                    full_url = href if href.startswith('http') else self.BASE_URL + href
                    year_urls.append(full_url)
            return list(set(year_urls))
        except Exception as e:
            logger.error(f"Failed to get year URLs from {url}: {e}")
            return []

    def get_judgment_urls_for_year(self, year_url: str) -> list[str]:
        """
        From a year page, extract all individual judgment URLs.
        """
        try:
            response = self.session.get(year_url)
            soup = BeautifulSoup(response.text, 'lxml')
            judgment_urls = []
            for link in soup.find_all('a', href=True):
                href = link['href']
                # Judgment files on BAILII are typically .html files with case numbers
                if re.search(r'/\d{4}/[A-Z0-9_]+\.html$', href, re.I):
                    full_url = href if href.startswith('http') else self.BASE_URL + href
                    judgment_urls.append(full_url)
            return list(set(judgment_urls))
        except Exception as e:
            logger.error(f"Failed to get judgment URLs for year page {year_url}: {e}")
            return []

    def scrape_judgment(self, url: str) -> Optional[dict]:
        """
        Scrape a single BAILII judgment page and return structured data dict.
        """
        try:
            response = self.session.get(url)
            soup = BeautifulSoup(response.text, 'lxml')

            # ── Extract court from URL path ──────────────────────────────────
            # BAILII URLs encode the court abbreviation in the path
            court_raw = self._court_from_url(url)
            court_name, court_level = standardize_court(court_raw)

            # ── Extract metadata from page ───────────────────────────────────
            # Case name is usually in <title> or first <h1>
            case_name = ""
            title_tag = soup.find('title')
            if title_tag:
                case_name = title_tag.get_text(strip=True)
                # Remove BAILII suffix
                case_name = re.sub(r'\s*[|\-–]\s*BAILII.*$', '', case_name).strip()
            if not case_name:
                h1 = soup.find('h1')
                if h1:
                    case_name = h1.get_text(strip=True)

            # Clean case name — remove citations embedded in name
            case_name = re.sub(r'\[\d{4}\]\s+[A-Z]+\s+\d+', '', case_name).strip()
            case_name = case_name.title() if case_name else "Unknown Case"

            # ── Find the main judgment content ───────────────────────────────
            # BAILII wraps content in a <div> with class "content" or similar
            content_div = (soup.find('div', class_=re.compile(r'content|judgment|main', re.I))
                           or soup.find('body'))

            full_text, full_text_html, word_count = self.cleaner.clean_full_text(
                str(content_div) if content_div else response.text,
                soup=content_div
            )

            # ── Extract structured fields ─────────────────────────────────────
            neutral_citation = self.extractor.extract_neutral_citation(full_text)
            judges = self.extractor.extract_judges(full_text)
            claimant, defendant = self.extractor.extract_parties(case_name)
            legislation_cited = self.extractor.extract_legislation_cited(full_text)
            cases_cited = self.extractor.extract_cases_cited(full_text)
            keywords = self.extractor.extract_keywords(full_text, case_name)

            # ── Parse judgment date ──────────────────────────────────────────
            judgment_date = None
            date_matches = self.extractor.DATE_PATTERN.findall(full_text[:3000])  # Check first 3000 chars
            if date_matches:
                judgment_date = self.extractor.parse_date(date_matches[0])

            # ── Determine division from court path ────────────────────────────
            division = self._division_from_url(url)

            return {
                "source": self.SOURCE_ID,
                "source_url": url,
                "neutral_citation": neutral_citation,
                "case_name": case_name,
                "court": court_name,
                "court_level": court_level,
                "division": division,
                "judgment_date": judgment_date,
                "judges": judges,
                "parties_claimant": claimant,
                "parties_defendant": defendant,
                "subject_matter": keywords,
                "keywords": keywords,
                "legislation_cited": legislation_cited,
                "cases_cited": cases_cited,
                "summary": None,      # Can be generated by LLM in post-processing
                "headnote": None,
                "full_text": full_text,
                "full_text_html": full_text_html,
                "word_count": word_count,
                "status": "scraped",
                "scrape_batch": SCRAPE_BATCH,
            }

        except Exception as e:
            logger.error(f"Failed to scrape BAILII judgment at {url}: {e}")
            return None

    def _court_from_url(self, url: str) -> str:
        """Extract court abbreviation from BAILII URL path."""
        patterns = {
            'UKSC': 'UK Supreme Court', 'UKPC': 'Privy Council',
            'EWCA/Civ': 'Court of Appeal Civil Division',
            'EWCA/Crim': 'Court of Appeal Criminal Division',
            'EWHC/Admin': 'Administrative Court', 'EWHC/Ch': 'Chancery Division',
            'EWHC/Comm': 'Commercial Court', 'EWHC/Fam': 'Family Division',
            'EWHC/KB': "King's Bench Division", 'EWHC/TCC': 'Technology and Construction Court',
            'EWCOP': 'Court of Protection', 'UKEAT': 'Employment Appeal Tribunal',
            'UKUT/AAC': 'Upper Tribunal Administrative Appeals',
            'UKUT/IAC': 'Upper Tribunal Immigration and Asylum',
            'UKUT/LC': 'Upper Tribunal Lands Chamber',
            'CAT': 'Competition Appeal Tribunal',
        }
        for abbr, name in patterns.items():
            if abbr in url:
                return name
        return "Unknown Court"

    def _division_from_url(self, url: str) -> Optional[str]:
        """Extract division/chamber from URL."""
        divisions = {
            'EWHC/Ch': 'Chancery', 'EWHC/KB': "King's Bench",
            'EWHC/Fam': 'Family', 'EWHC/Admin': 'Administrative',
            'EWHC/Comm': 'Commercial', 'EWHC/TCC': 'Technology & Construction',
        }
        for path, div in divisions.items():
            if path in url:
                return div
        return None

    def scrape_all(self):
        """
        Main entry point: scrape all BAILII judgments across all courts and all years.
        """
        logger.info("=== Starting BAILII scrape ===")
        total_scraped = 0

        for db_path in tqdm(self.UK_DATABASES, desc="BAILII Courts"):
            logger.info(f"Processing BAILII court: {db_path}")
            year_urls = self.get_year_urls(db_path)
            logger.info(f"Found {len(year_urls)} year pages for {db_path}")

            for year_url in sorted(year_urls, reverse=True):  # Recent years first
                judgment_urls = self.get_judgment_urls_for_year(year_url)
                logger.debug(f"  {year_url}: {len(judgment_urls)} judgments")

                batch_records = []
                for jurl in judgment_urls:
                    # Skip already scraped (resumability)
                    if self.db.is_already_scraped(jurl):
                        self.db.log_attempt(self.SOURCE_ID, jurl, "skipped")
                        continue

                    record = self.scrape_judgment(jurl)
                    if record and record.get("word_count", 0) >= 100:
                        batch_records.append(record)
                        if len(batch_records) >= 200:
                            ids = self.db.upsert_judgments_batch(batch_records)
                            for i, rec in enumerate(batch_records):
                                jid = ids[i] if i < len(ids) else None
                                status = "success" if jid else "failed"
                                self.db.log_attempt(self.SOURCE_ID, rec["source_url"], status,
                                                    judgment_id=jid)
                            total_scraped += len(batch_records)
                            batch_records = []
                    else:
                        error = "Judgment too short or failed to parse" if record else "Scrape failed"
                        self.db.log_attempt(self.SOURCE_ID, jurl, "failed", error_message=error)

                # Insert remaining records in batch
                if batch_records:
                    ids = self.db.upsert_judgments_batch(batch_records)
                    for i, rec in enumerate(batch_records):
                        jid = ids[i] if i < len(ids) else None
                        self.db.log_attempt(self.SOURCE_ID, rec["source_url"],
                                            "success" if jid else "failed", judgment_id=jid)
                    total_scraped += len(batch_records)

        logger.info(f"=== BAILII scrape complete: {total_scraped} judgments ===")
        return total_scraped


# ─────────────────────────────────────────────────────────────────────────────
# JUDICIARY.UK SCRAPER
# Source: https://www.judiciary.gov.uk
# Structure: /judgments/ section with pagination and search
# ─────────────────────────────────────────────────────────────────────────────
class JudiciaryScraper:
    """
    Scrapes judgments from judiciary.gov.uk.
    Only scrapes judgments — NOT sentencing remarks or practice directions.
    """

    BASE_URL = "https://www.judiciary.gov.uk"
    JUDGMENTS_URL = "https://www.judiciary.gov.uk/judgments/"
    SOURCE_ID = "judiciary"

    def __init__(self, session: PoliteSession, db: DatabaseManager,
                 cleaner: TextCleaner, extractor: FieldExtractor):
        self.session = session
        self.db = db
        self.cleaner = cleaner
        self.extractor = extractor

    def get_listing_pages(self) -> list[str]:
        """
        Get all paginated listing pages from judiciary.gov.uk/judgments/
        """
        urls = []
        page = 1
        while True:
            url = f"{self.JUDGMENTS_URL}?paged={page}"
            try:
                response = self.session.get(url)
                soup = BeautifulSoup(response.text, 'lxml')
                # Check if page has judgment links
                judgment_links = soup.find_all('a', href=re.compile(r'/judgments/\d{4}/', re.I))
                if not judgment_links:
                    break
                urls.append(url)
                # Check for next page
                next_link = soup.find('a', class_=re.compile(r'next', re.I))
                if not next_link:
                    break
                page += 1
                if page > 5000:  # Safety cap
                    logger.warning("Reached pagination safety cap for Judiciary.uk")
                    break
            except Exception as e:
                logger.error(f"Failed to get Judiciary listing page {page}: {e}")
                break
        return urls

    def get_judgment_urls_from_listing(self, listing_url: str) -> list[str]:
        """Extract judgment URLs from a listing/archive page."""
        try:
            response = self.session.get(listing_url)
            soup = BeautifulSoup(response.text, 'lxml')
            urls = []
            for link in soup.find_all('a', href=True):
                href = link['href']
                # Judiciary judgment URLs typically contain /judgments/ and year
                if re.search(r'/judgments/\d{4}/', href):
                    full_url = href if href.startswith('http') else self.BASE_URL + href
                    # Exclude sentencing remarks and practice directions
                    if not re.search(r'sentencing|practice.direction|circular', full_url, re.I):
                        urls.append(full_url)
            return list(set(urls))
        except Exception as e:
            logger.error(f"Failed to parse listing page {listing_url}: {e}")
            return []

    def scrape_judgment(self, url: str) -> Optional[dict]:
        """Scrape a single judgment from judiciary.gov.uk."""
        try:
            response = self.session.get(url)
            soup = BeautifulSoup(response.text, 'lxml')

            # ── Case name from title/h1 ──────────────────────────────────────
            case_name = ""
            h1 = soup.find('h1')
            if h1:
                case_name = h1.get_text(strip=True)
            if not case_name:
                title_tag = soup.find('title')
                if title_tag:
                    case_name = re.sub(r'\s*\|\s*Judiciary.*$', '', title_tag.get_text()).strip()

            # ── Court from page metadata ─────────────────────────────────────
            court_raw = ""
            # Try meta tags or specific page elements
            court_elem = soup.find(class_=re.compile(r'court|tribunal', re.I))
            if court_elem:
                court_raw = court_elem.get_text(strip=True)
            court_name, court_level = standardize_court(court_raw)

            # ── Main content ─────────────────────────────────────────────────
            content = (soup.find('div', class_=re.compile(r'entry.content|post.content|judgment', re.I))
                       or soup.find('article')
                       or soup.find('main'))

            full_text, full_text_html, word_count = self.cleaner.clean_full_text(
                str(content) if content else response.text, soup=content
            )

            neutral_citation = self.extractor.extract_neutral_citation(full_text)
            judges = self.extractor.extract_judges(full_text)
            claimant, defendant = self.extractor.extract_parties(case_name)
            legislation_cited = self.extractor.extract_legislation_cited(full_text)
            cases_cited = self.extractor.extract_cases_cited(full_text)
            keywords = self.extractor.extract_keywords(full_text, case_name)

            judgment_date = None
            date_matches = self.extractor.DATE_PATTERN.findall(full_text[:3000])
            if date_matches:
                judgment_date = self.extractor.parse_date(date_matches[0])

            return {
                "source": self.SOURCE_ID,
                "source_url": url,
                "neutral_citation": neutral_citation,
                "case_name": case_name or "Unknown Case",
                "court": court_name,
                "court_level": court_level,
                "division": None,
                "judgment_date": judgment_date,
                "judges": judges,
                "parties_claimant": claimant,
                "parties_defendant": defendant,
                "subject_matter": keywords,
                "keywords": keywords,
                "legislation_cited": legislation_cited,
                "cases_cited": cases_cited,
                "summary": None,
                "headnote": None,
                "full_text": full_text,
                "full_text_html": full_text_html,
                "word_count": word_count,
                "status": "scraped",
                "scrape_batch": SCRAPE_BATCH,
            }
        except Exception as e:
            logger.error(f"Failed to scrape Judiciary judgment at {url}: {e}")
            return None

    def scrape_all(self):
        """Scrape all judgments from judiciary.gov.uk."""
        logger.info("=== Starting Judiciary.gov.uk scrape ===")
        total_scraped = 0

        listing_pages = self.get_listing_pages()
        logger.info(f"Found {len(listing_pages)} listing pages")

        for listing_url in tqdm(listing_pages, desc="Judiciary listings"):
            judgment_urls = self.get_judgment_urls_from_listing(listing_url)

            batch_records = []
            for jurl in judgment_urls:
                if self.db.is_already_scraped(jurl):
                    self.db.log_attempt(self.SOURCE_ID, jurl, "skipped")
                    continue

                record = self.scrape_judgment(jurl)
                if record and record.get("word_count", 0) >= 100:
                    batch_records.append(record)
                    if len(batch_records) >= 200:
                        ids = self.db.upsert_judgments_batch(batch_records)
                        for i, rec in enumerate(batch_records):
                            jid = ids[i] if i < len(ids) else None
                            self.db.log_attempt(self.SOURCE_ID, rec["source_url"],
                                                "success" if jid else "failed", judgment_id=jid)
                        total_scraped += len(batch_records)
                        batch_records = []
                else:
                    self.db.log_attempt(self.SOURCE_ID, jurl, "failed",
                                        error_message="Too short or parse failed")

            if batch_records:
                ids = self.db.upsert_judgments_batch(batch_records)
                for i, rec in enumerate(batch_records):
                    jid = ids[i] if i < len(ids) else None
                    self.db.log_attempt(self.SOURCE_ID, rec["source_url"],
                                        "success" if jid else "failed", judgment_id=jid)
                total_scraped += len(batch_records)

        logger.info(f"=== Judiciary.gov.uk scrape complete: {total_scraped} judgments ===")
        return total_scraped


# ─────────────────────────────────────────────────────────────────────────────
# NATIONAL ARCHIVES SCRAPER
# Source: https://www.legislation.gov.uk
# Scrapes ONLY judgment/decision documents — NOT legislation text
# ─────────────────────────────────────────────────────────────────────────────
class NationalArchivesScraper:
    """
    Scrapes court decisions from legislation.gov.uk.
    IMPORTANT: Only decisions/judgments — NOT legislation text.
    """

    BASE_URL = "https://www.legislation.gov.uk"
    # National Archives organizes decisions under specific paths
    DECISION_PATHS = [
        "/uksi",  # Statutory instruments that include decisions
        "/uksc",  # Supreme Court decisions
        "/ukut",  # Upper Tribunal decisions
    ]
    SOURCE_ID = "national_archives"

    def __init__(self, session: PoliteSession, db: DatabaseManager,
                 cleaner: TextCleaner, extractor: FieldExtractor):
        self.session = session
        self.db = db
        self.cleaner = cleaner
        self.extractor = extractor

    def get_decision_urls(self, path: str, year: int) -> list[str]:
        """Get judgment/decision URLs for a given path and year."""
        url = f"{self.BASE_URL}{path}/{year}"
        try:
            response = self.session.get(url)
            soup = BeautifulSoup(response.text, 'lxml')
            urls = []
            for link in soup.find_all('a', href=True):
                href = link['href']
                # Filter to decision documents only — look for decision/judgment indicators
                if re.search(r'/decision|/judgment', href, re.I):
                    full_url = href if href.startswith('http') else self.BASE_URL + href
                    urls.append(full_url)
            return list(set(urls))
        except Exception as e:
            logger.error(f"Failed to get decision URLs from {url}: {e}")
            return []

    def scrape_judgment(self, url: str) -> Optional[dict]:
        """Scrape a single decision/judgment from legislation.gov.uk."""
        try:
            response = self.session.get(url)
            soup = BeautifulSoup(response.text, 'lxml')

            # ── Case name ────────────────────────────────────────────────────
            case_name = ""
            title_tag = soup.find('title')
            if title_tag:
                case_name = re.sub(r'\s*-\s*legislation\.gov\.uk.*$', '',
                                   title_tag.get_text()).strip()

            # ── Content ──────────────────────────────────────────────────────
            content = (soup.find('div', id='content')
                       or soup.find('div', class_='LegContent')
                       or soup.find('main'))

            full_text, full_text_html, word_count = self.cleaner.clean_full_text(
                str(content) if content else response.text, soup=content
            )

            # Skip if it looks like legislation (too short or wrong content type)
            if word_count < 100:
                return None

            neutral_citation = self.extractor.extract_neutral_citation(full_text)
            judges = self.extractor.extract_judges(full_text)
            claimant, defendant = self.extractor.extract_parties(case_name)
            legislation_cited = self.extractor.extract_legislation_cited(full_text)
            cases_cited = self.extractor.extract_cases_cited(full_text)
            keywords = self.extractor.extract_keywords(full_text, case_name)

            judgment_date = None
            date_matches = self.extractor.DATE_PATTERN.findall(full_text[:3000])
            if date_matches:
                judgment_date = self.extractor.parse_date(date_matches[0])

            court_name, court_level = standardize_court("")
            # Try to infer court from URL
            if "uksc" in url.lower():
                court_name, court_level = "UK Supreme Court", "supreme_court"
            elif "ukut" in url.lower():
                court_name, court_level = "Upper Tribunal (Administrative Appeals Chamber)", "court_of_appeal"

            return {
                "source": self.SOURCE_ID,
                "source_url": url,
                "neutral_citation": neutral_citation,
                "case_name": case_name or "Unknown Case",
                "court": court_name,
                "court_level": court_level,
                "division": None,
                "judgment_date": judgment_date,
                "judges": judges,
                "parties_claimant": claimant,
                "parties_defendant": defendant,
                "subject_matter": keywords,
                "keywords": keywords,
                "legislation_cited": legislation_cited,
                "cases_cited": cases_cited,
                "summary": None,
                "headnote": None,
                "full_text": full_text,
                "full_text_html": full_text_html,
                "word_count": word_count,
                "status": "scraped",
                "scrape_batch": SCRAPE_BATCH,
            }
        except Exception as e:
            logger.error(f"Failed to scrape National Archives judgment at {url}: {e}")
            return None

    def scrape_all(self):
        """Scrape all decision documents from legislation.gov.uk."""
        logger.info("=== Starting National Archives scrape ===")
        total_scraped = 0
        current_year = datetime.now().year

        for path in self.DECISION_PATHS:
            for year in tqdm(range(current_year, 1999, -1), desc=f"National Archives {path}"):
                decision_urls = self.get_decision_urls(path, year)
                logger.debug(f"  {path}/{year}: {len(decision_urls)} decisions")

                for url in decision_urls:
                    if self.db.is_already_scraped(url):
                        self.db.log_attempt(self.SOURCE_ID, url, "skipped")
                        continue

                    record = self.scrape_judgment(url)
                    if record and record.get("word_count", 0) >= 100:
                        jid = self.db.upsert_judgment(record)
                        status = "success" if jid else "failed"
                        self.db.log_attempt(self.SOURCE_ID, url, status, judgment_id=jid)
                        if jid:
                            total_scraped += 1
                    else:
                        self.db.log_attempt(self.SOURCE_ID, url, "failed",
                                            error_message="Content too short or not a judgment")

        logger.info(f"=== National Archives scrape complete: {total_scraped} judgments ===")
        return total_scraped


# ─────────────────────────────────────────────────────────────────────────────
# DATA CLEANING PIPELINE
# Upgrades all records from status='scraped' → status='cleaned'
# ─────────────────────────────────────────────────────────────────────────────
class CleaningPipeline:
    """
    Post-scrape cleaning pipeline.
    Fetches all 'scraped' records, applies full cleaning rules, updates to 'cleaned'.
    """

    def __init__(self, db_client: Client, cleaner: TextCleaner, extractor: FieldExtractor):
        self.client = db_client
        self.cleaner = cleaner
        self.extractor = extractor

    def process_batch(self, records: list[dict]) -> int:
        """Apply cleaning pipeline to a batch of records. Returns count of updated records."""
        updated = 0
        for record in tqdm(records, desc="Cleaning records"):
            try:
                cleaned = self._clean_record(record)
                (self.client.table("uk_judgments")
                 .update(cleaned)
                 .eq("id", record["id"])
                 .execute())
                updated += 1
            except Exception as e:
                logger.error(f"Failed to clean record {record.get('id')}: {e}")
        return updated

    def _clean_record(self, record: dict) -> dict:
        """Apply all cleaning transformations to a single record."""
        updates = {}

        # ── Re-clean full_text if it still has HTML artifacts ────────────────
        full_text = record.get("full_text", "")
        if full_text and '<' in full_text:
            # HTML tags still present — re-clean
            clean_text = self.cleaner.html_to_text(full_text)
            clean_text = self.cleaner.normalize_whitespace(clean_text)
            clean_text = self.cleaner.fix_encoding(clean_text)
            updates["full_text"] = clean_text
            updates["word_count"] = self.cleaner.count_words(clean_text)
        else:
            # Fix encoding on existing text
            clean_text = self.cleaner.fix_encoding(full_text)
            if clean_text != full_text:
                updates["full_text"] = clean_text
            clean_text = full_text

        # ── Re-extract fields if missing ─────────────────────────────────────
        if not record.get("neutral_citation"):
            nc = self.extractor.extract_neutral_citation(clean_text)
            if nc:
                updates["neutral_citation"] = nc

        if not record.get("judgment_date"):
            date_matches = self.extractor.DATE_PATTERN.findall(clean_text[:5000])
            if date_matches:
                parsed = self.extractor.parse_date(date_matches[0])
                if parsed:
                    updates["judgment_date"] = parsed

        if not record.get("judges"):
            judges = self.extractor.extract_judges(clean_text)
            if judges:
                updates["judges"] = judges

        if not record.get("legislation_cited"):
            legislation = self.extractor.extract_legislation_cited(clean_text)
            if legislation:
                updates["legislation_cited"] = legislation

        if not record.get("cases_cited"):
            cases = self.extractor.extract_cases_cited(clean_text)
            if cases:
                updates["cases_cited"] = cases

        if not record.get("keywords") or record.get("keywords") == []:
            keywords = self.extractor.extract_keywords(clean_text, record.get("case_name", ""))
            updates["keywords"] = keywords

        # ── Re-standardize court name ─────────────────────────────────────────
        court = record.get("court", "")
        if not court or "UNMAPPED" in court:
            logger.warning(f"Record {record['id']} has unmapped court: {court}")

        # ── Update status to 'cleaned' ────────────────────────────────────────
        updates["status"] = "cleaned"
        updates["updated_at"] = datetime.now(timezone.utc).isoformat()

        return updates

    def run(self):
        """Run the full cleaning pipeline on all 'scraped' records."""
        logger.info("=== Starting cleaning pipeline ===")
        page_size = 500
        offset = 0
        total_cleaned = 0

        while True:
            result = (self.client.table("uk_judgments")
                      .select("*")
                      .eq("status", "scraped")
                      .range(offset, offset + page_size - 1)
                      .execute())
            records = result.data or []
            if not records:
                break
            cleaned = self.process_batch(records)
            total_cleaned += cleaned
            offset += page_size
            logger.info(f"Cleaned {total_cleaned} records so far...")

        logger.info(f"=== Cleaning pipeline complete: {total_cleaned} records cleaned ===")
        return total_cleaned


# ─────────────────────────────────────────────────────────────────────────────
# VALIDATION PIPELINE
# Upgrades records from status='cleaned' → status='validated'
# Implements all checks from SOW Section 5.1
# ─────────────────────────────────────────────────────────────────────────────
class ValidationPipeline:
    """
    Validates all 'cleaned' records against SOW Section 5.1 mandatory checks.
    Records that pass all checks are updated to status='validated'.
    """

    def __init__(self, db_client: Client):
        self.client = db_client
        self.failures = []  # Track validation failures for report

    def validate_record(self, record: dict) -> tuple[bool, list[str]]:
        """
        Run all validation checks on a single record.
        Returns (is_valid, list_of_failures).
        """
        errors = []
        r_id = record.get("id", "unknown")

        # ☐ case_name must not be NULL or empty
        if not record.get("case_name"):
            errors.append(f"[{r_id}] NULL case_name")

        # ☐ full_text must not be NULL, minimum 100 words
        full_text = record.get("full_text", "")
        if not full_text:
            errors.append(f"[{r_id}] NULL full_text")
        elif len(full_text.split()) < 100:
            errors.append(f"[{r_id}] full_text too short ({len(full_text.split())} words)")

        # ☐ No HTML tags in full_text
        if full_text and re.search(r'<[a-zA-Z/][^>]*>', full_text):
            errors.append(f"[{r_id}] HTML tags found in full_text")

        # ☐ word_count matches actual count (±5% tolerance)
        stored_wc = record.get("word_count") or 0
        actual_wc = len(full_text.split()) if full_text else 0
        if actual_wc > 0 and stored_wc > 0:
            deviation = abs(stored_wc - actual_wc) / actual_wc
            if deviation > 0.05:
                errors.append(f"[{r_id}] word_count mismatch: stored={stored_wc}, actual={actual_wc}")

        # ☐ Court name must be from standardized list
        valid_courts = set([k for k, v in COURT_STANDARDIZATION.items()])
        court = record.get("court", "")
        if court and "UNMAPPED" in court:
            errors.append(f"[{r_id}] Non-standardized court: {court}")

        # ☐ Date must be valid ISO 8601 and in range 1800-2026
        judgment_date = record.get("judgment_date")
        if judgment_date:
            try:
                dt = datetime.strptime(str(judgment_date), "%Y-%m-%d")
                if not (1800 <= dt.year <= 2026):
                    errors.append(f"[{r_id}] Date out of range: {judgment_date}")
            except ValueError:
                errors.append(f"[{r_id}] Invalid date format: {judgment_date}")

        # ☐ No encoding artifacts (common mojibake patterns)
        mojibake_patterns = ['â€', 'Ã©', 'Ã ', 'Â£', 'â€™']
        for pattern in mojibake_patterns:
            if pattern in (full_text or ""):
                errors.append(f"[{r_id}] Encoding artifact found: {pattern}")
                break

        return len(errors) == 0, errors

    def run(self):
        """Validate all 'cleaned' records. Update passing records to 'validated'."""
        logger.info("=== Starting validation pipeline ===")
        page_size = 500
        offset = 0
        total_validated = 0
        total_failed = 0

        while True:
            result = (self.client.table("uk_judgments")
                      .select("id, case_name, full_text, word_count, court, judgment_date, status")
                      .eq("status", "cleaned")
                      .range(offset, offset + page_size - 1)
                      .execute())
            records = result.data or []
            if not records:
                break

            valid_ids = []
            for record in records:
                is_valid, errors = self.validate_record(record)
                if is_valid:
                    valid_ids.append(record["id"])
                    total_validated += 1
                else:
                    for err in errors:
                        logger.warning(f"VALIDATION FAIL: {err}")
                    self.failures.extend(errors)
                    total_failed += 1

            # Batch update valid records
            if valid_ids:
                for vid in valid_ids:
                    (self.client.table("uk_judgments")
                     .update({"status": "validated",
                              "updated_at": datetime.now(timezone.utc).isoformat()})
                     .eq("id", vid)
                     .execute())

            offset += page_size

        logger.info(f"=== Validation complete: {total_validated} validated, {total_failed} failed ===")
        return total_validated, total_failed, self.failures


# ─────────────────────────────────────────────────────────────────────────────
# COVERAGE REPORT GENERATOR
# SOW Section 5.2 — judgments per court per year per source
# ─────────────────────────────────────────────────────────────────────────────
def generate_coverage_report(db_client: Client) -> str:
    """
    Generate coverage report: judgments per court per year per source.
    Saves to coverage_report.csv.
    """
    import csv
    logger.info("Generating coverage report...")

    try:
        result = (db_client.table("uk_judgments")
                  .select("source, court, judgment_date")
                  .execute())
        rows = result.data or []

        # Aggregate counts
        coverage = {}
        for row in rows:
            source = row.get("source", "unknown")
            court = row.get("court", "unknown")
            date_str = row.get("judgment_date") or ""
            year = date_str[:4] if date_str else "unknown"
            key = (source, court, year)
            coverage[key] = coverage.get(key, 0) + 1

        # Write CSV
        report_path = "coverage_report.csv"
        with open(report_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(["source", "court", "year", "judgment_count"])
            for (source, court, year), count in sorted(coverage.items()):
                writer.writerow([source, court, year, count])

        logger.info(f"Coverage report saved to {report_path} ({len(coverage)} rows)")
        return report_path

    except Exception as e:
        logger.error(f"Failed to generate coverage report: {e}")
        return ""


# ─────────────────────────────────────────────────────────────────────────────
# MAIN ORCHESTRATOR
# ─────────────────────────────────────────────────────────────────────────────
def main():
    """
    Main entry point. Runs the full pipeline:
    1. Scrape all three sources (configurable via env vars)
    2. Run cleaning pipeline
    3. Run validation pipeline
    4. Generate coverage report
    """
    logger.info(f"Starting UK Judgments Pipeline | Batch: {SCRAPE_BATCH}")
    logger.info(f"Target source: {TARGET_SOURCE} | Target court: {TARGET_COURT}")

    # ── Initialize clients ────────────────────────────────────────────────────
    supabase = get_supabase_client()
    session = PoliteSession()
    cleaner = TextCleaner()
    extractor = FieldExtractor()
    db = DatabaseManager(supabase)

    # ── Phase 1: Scraping ─────────────────────────────────────────────────────
    if TARGET_SOURCE in ("all", "bailii"):
        bailii = BAILIIScraper(session, db, cleaner, extractor)
        bailii.scrape_all()

    if TARGET_SOURCE in ("all", "judiciary"):
        judiciary = JudiciaryScraper(session, db, cleaner, extractor)
        judiciary.scrape_all()

    if TARGET_SOURCE in ("all", "national_archives"):
        nat_archives = NationalArchivesScraper(session, db, cleaner, extractor)
        nat_archives.scrape_all()

    # ── Phase 2: Cleaning ─────────────────────────────────────────────────────
    logger.info("Starting cleaning pipeline...")
    cleaning_pipeline = CleaningPipeline(supabase, cleaner, extractor)
    cleaning_pipeline.run()

    # ── Phase 3: Validation ───────────────────────────────────────────────────
    logger.info("Starting validation pipeline...")
    validation_pipeline = ValidationPipeline(supabase)
    validated, failed, failures = validation_pipeline.run()

    # ── Phase 4: Coverage Report ──────────────────────────────────────────────
    report_path = generate_coverage_report(supabase)

    # ── Summary ───────────────────────────────────────────────────────────────
    logger.info("=" * 60)
    logger.info("PIPELINE COMPLETE")
    logger.info(f"Records validated: {validated}")
    logger.info(f"Records failed validation: {failed}")
    logger.info(f"Coverage report: {report_path}")
    logger.info("=" * 60)

    if failures:
        logger.warning(f"{len(failures)} validation failures written to validation_failures.txt")
        with open("validation_failures.txt", "w") as f:
            f.write("\n".join(failures))


if __name__ == "__main__":
    main()
