"""
Normalisation des valeurs de champs pour l'initialisation RNeST (rnest_init).

Les valeurs brutes de chaque source restent dans la sortie. En plus, on calcule pour
chaque champ :
- une valeur normalisée par valeur brute. Les valeurs brutes qui ont la même valeur
  normalisée sont regroupées ;
- un statut :
    accord          toutes les sources donnent la même valeur une fois normalisée
    source_unique   une seule source renseigne le champ
    variantes       plusieurs valeurs, mais compatibles : chaque paire de sources a au
                    moins une valeur compatible (libellé inclus dans l'autre, même domaine
                    web, même unité urbaine, même département pour le code postal…)
    conflit         au moins deux sources n'ont aucune valeur compatible : vrai conflit
    non_comparable  valeurs différentes pour un champ dont les sources n'ont pas la même
                    définition (type : nomenclatures différentes ; année de début)
- la valeur retenue : celle donnée par le plus de sources (puis RNSR, CNRS, ROR), sauf
  en cas de conflit ou de non_comparable (null). Pour les champs multivalués (codes
  d'unité, identifiants), la liste des valeurs.

Normalisations par champ :
- libellés : espaces, apostrophes, mentions de codes et de dates retirées (« (EA 7294 -
  UR 7294 depuis 01.01.2020) »), casse et accents rétablis pour les libellés en
  majuscules à partir du vocabulaire des libellés en casse mixte de toutes les sources,
  fautes de frappe corrigées quand un mot rare est à une lettre d'un mot fréquent ;
- sigle : préfixe de code retiré (« UMR CEREGE » -> « CEREGE ») ;
- code d'unité : famille + numéro (EA 7294 = UR 7294) ;
- localité : nom officiel de la commune (référentiel géographique MESR / INSEE), avec
  correction des fautes de frappe par proximité dans le département du code postal ;
- code postal : 5 chiffres ; compatibles dans le même département (codes CEDEX) ;
- site web : schéma et domaine en minuscules, sans « / » final ; comparaison sans
  schéma ni « www » ; compatibles sur le même domaine ;
- adresse : sans code postal ni ville, abréviations développées pour la comparaison,
  compatibles si elles partagent une voie (numéro + type + nom), ou si l'une n'en a pas ;
- coordonnées : compatibles à moins de 5 km ;
- pays : ISO 3166 alpha-2.
"""
import json
import math
import re
from collections import Counter, defaultdict
from difflib import SequenceMatcher, get_close_matches
from typing import Optional

from unidecode import unidecode

from project.server.main import diagnostic_rnsr as diag

SOURCE_PRIORITY = {'rnsr': 0, 'cnrs': 1, 'ror': 2}
MULTI_VALUED = {'code_unite', 'idref', 'hal', 'isni', 'wikidata', 'institut_cnrs_secondaire'}
NOT_COMPARABLE = {'type', 'annee_debut'}

LABEL_SIMILARITY_SAME = 0.92      # fautes de frappe, pluriels : même valeur normalisée
LABEL_SIMILARITY_COMPATIBLE = 0.8
GPS_COMPATIBLE_KM = 5.0
TYPO_RARE_MAX = 1                 # un mot vu au plus une fois...
TYPO_FREQUENT_MIN = 30            # ... à une lettre d'un mot vu au moins 30 fois
TYPO_MIN_LENGTH = 9               # mots courts : trop d'homonymes (murine / marine)

FRENCH_STOPWORDS = {'de', 'du', 'des', 'la', 'le', 'les', 'et', 'en', 'pour', 'sur', 'a', 'au', 'aux',
                    'd', 'l', 'dans', 'par', 'avec', 'un', 'une', 'sous'}
STREET_TYPES = {
    'rue': 'rue', 'r': 'rue', 'avenue': 'avenue', 'av': 'avenue', 'ave': 'avenue',
    'boulevard': 'boulevard', 'bd': 'boulevard', 'bld': 'boulevard', 'blvd': 'boulevard',
    'place': 'place', 'pl': 'place', 'chemin': 'chemin', 'ch': 'chemin', 'che': 'chemin',
    'allee': 'allee', 'all': 'allee', 'quai': 'quai', 'cours': 'cours', 'crs': 'cours',
    'route': 'route', 'rte': 'route', 'impasse': 'impasse', 'imp': 'impasse', 'square': 'square', 'sq': 'square',
    'parvis': 'parvis', 'esplanade': 'esplanade', 'voie': 'voie', 'passage': 'passage', 'pass': 'passage',
    'promenade': 'promenade', 'rond': 'rond point', 'faubourg': 'faubourg', 'fg': 'faubourg', 'sente': 'sente',
    'mail': 'mail', 'parc': 'parc', 'domaine': 'domaine', 'campus': 'campus', 'site': 'site',
}
STREET_REGEX = re.compile(r'\b(\d{1,4})\s*(?:bis|ter|b)?\s*,?\s*(' + '|'.join(sorted(STREET_TYPES, key=len, reverse=True))
                          + r')\b\.?\s+((?:[a-z0-9]+\s*){1,3})')
WORD_REGEX = re.compile(r"[A-Za-zÀ-ÖØ-öø-ÿŒœ]+")
ROMAN = re.compile(r'^(?=[IVXLC]+$)C{0,3}(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})$')


# ---------------------------------------------------------------------------
# Texte
# ---------------------------------------------------------------------------

def clean_spaces(text) -> str:
    if not isinstance(text, str):
        return ''
    text = text.replace(' ', ' ').replace('’', "'").replace('‘', "'").replace('`', "'")
    text = re.sub(r'[\t\r\n]+', ' ', text)
    text = re.sub(r'\s+([,.;:)])', r'\1', text)
    text = re.sub(r'([(])\s+', r'\1', text)
    text = re.sub(r"\b([LlDdJjNnSsCcMmTt]|[Qq]u|[Jj]usqu|[Ll]orsqu|[Pp]uisqu)\s*'\s*", r"\1'", text)
    text = re.sub(r'\s*,\s*,+', ',', text)
    text = re.sub(r'\s+', ' ', text).strip(' ,;-')
    return text


def mostly_upper(text: str) -> bool:
    letters = [c for c in text if c.isalpha()]
    return len(letters) >= 4 and sum(c.isupper() for c in letters) / len(letters) > 0.8


def has_accents(text: str) -> bool:
    return unidecode(text) != text


def word_key(word: str) -> str:
    return unidecode(word).lower()


class Vocabulary:
    """
    Formes des mots observées dans les textes en casse mixte de toutes les sources :
    sert à remettre en casse normale (avec accents) les textes en majuscules, et à
    repérer les fautes de frappe (mot rare à une lettre d'un mot fréquent).
    """

    def __init__(self, texts):
        self.forms = defaultdict(Counter)   # clé -> formes vues hors début de texte
        self.counts = Counter()              # clé -> nombre d'occurrences (tous textes)
        for text in texts:
            text = clean_spaces(text)
            if not text:
                continue
            words = WORD_REGEX.findall(text)
            for w in words:
                self.counts[word_key(w)] += 1
            if mostly_upper(text):
                continue
            for i, w in enumerate(words):
                if i > 0:
                    self.forms[word_key(w)][w] += 1
        self.by_length = defaultdict(list)
        for k, n in self.counts.items():
            if n >= TYPO_FREQUENT_MIN and len(k) >= TYPO_MIN_LENGTH - 1:
                self.by_length[len(k)].append(k)

    def form(self, word: str) -> str:
        """
        Forme usuelle d'un mot écrit en majuscules : en minuscules si on le voit souvent
        ainsi (nom commun), sinon avec une capitale (nom propre), en majuscules seulement
        pour un sigle court presque toujours écrit ainsi (CNRS, INSERM). Avec accents si
        la forme accentuée est courante.
        """
        if ROMAN.match(word) and 2 <= len(word) <= 4:
            return word
        k = word_key(word)
        if k in FRENCH_STOPWORDS:
            return word.lower()
        forms = self.forms.get(k)
        if not forms:
            return word if len(word) <= 3 else word.capitalize()
        total = sum(forms.values())
        upper = sum(n for f, n in forms.items() if f.isupper() and len(f) > 1)
        lower = Counter({f: n for f, n in forms.items() if f.islower()})
        cap = Counter({f: n for f, n in forms.items() if f[0].isupper() and not f.isupper()})
        if upper >= 0.75 * total and len(word) <= 6:
            return word
        pool = lower if sum(lower.values()) >= 0.3 * total else (cap or lower)
        if not pool:
            return word.capitalize()
        best = pool.most_common(1)[0][0]
        accented = [f for f, n in pool.items() if has_accents(f) and n >= 0.25 * pool[best]]
        return max(accented, key=lambda f: pool[f]) if accented else best

    def recase(self, text: str, keep_upper=()) -> str:
        """« INSTITUT DE RECHERCHE EN DROIT PRIVE » -> « Institut de recherche en droit privé »."""
        keep = {word_key(k) for k in keep_upper if k}
        out, first = [], text[:1].isalpha()
        for token in re.split(r"([A-Za-zÀ-ÖØ-öø-ÿŒœ]+)", text):
            if not token or not token[0].isalpha():
                out.append(token)
                continue
            word = token if word_key(token) in keep else self.form(token)
            if first:
                word = word[0].upper() + word[1:]
                first = False
            out.append(word)
        return ''.join(out)

    def correct(self, word: str) -> Optional[str]:
        """Mot rare à une lettre (substitution, insertion, suppression, inversion) d'un mot fréquent."""
        k = word_key(word)
        if len(k) < TYPO_MIN_LENGTH or self.counts[k] > TYPO_RARE_MAX:
            return None
        # sigles en casse mixte (IRMaGe, EconomiX) ou en majuscules, mots du dictionnaire : pas de correction
        if any(c.isupper() for c in word[1:]) or known_word(word):
            return None
        candidates = [c for n in (len(k) - 1, len(k), len(k) + 1) for c in self.by_length.get(n, [])
                      if c[0] == k[0] and edit_distance_one(k, c)]
        if len(candidates) != 1:
            return None
        # singulier / pluriel, masculin / féminin : pas une faute
        a, b = sorted((k, candidates[0]), key=len)
        if b.startswith(a) and b[len(a):] in ('s', 'x', 'e', 'es') or a.rstrip('sxe') == b.rstrip('sxe'):
            return None
        forms = self.forms.get(candidates[0])
        if not forms:
            return None
        best = forms.most_common(1)[0][0]
        best = best.lower() if word[0].islower() else best[0].upper() + best[1:]
        return best

    def fix_typos(self, text: str) -> tuple:
        corrections = []

        def repl(m):
            fixed = self.correct(m.group(0))
            if fixed and fixed != m.group(0):
                corrections.append(f'{m.group(0)} -> {fixed}')
                return fixed
            return m.group(0)
        return WORD_REGEX.sub(repl, text), corrections


_DICTIONARIES = None


def known_word(word: str) -> bool:
    """Mot du dictionnaire français ou anglais (pyspellchecker) : jamais « corrigé ».
    Sans dictionnaire, aucun mot n'est corrigé."""
    global _DICTIONARIES
    if _DICTIONARIES is None:
        try:
            from spellchecker import SpellChecker
            _DICTIONARIES = [SpellChecker(language='fr'), SpellChecker(language='en')]
        except Exception:
            _DICTIONARIES = []
    if not _DICTIONARIES:
        return True
    w = word.lower()
    return any(w in d or unidecode(w) in d for d in _DICTIONARIES)


def edit_distance_one(a: str, b: str) -> bool:
    if a == b or abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        diff = [i for i in range(len(a)) if a[i] != b[i]]
        return len(diff) == 1 or (len(diff) == 2 and diff[1] == diff[0] + 1
                                  and a[diff[0]] == b[diff[1]] and a[diff[1]] == b[diff[0]])
    if len(a) > len(b):
        a, b = b, a
    i = 0
    while i < len(a) and a[i] == b[i]:
        i += 1
    return a[i:] == b[i + 1:]


# ---------------------------------------------------------------------------
# Normalisation par champ : (valeur normalisée, clé de comparaison, corrections)
# ---------------------------------------------------------------------------

CODE_IN_PARENS = re.compile(r'\s*[(\[][^()\[\]]*?(?:' + diag.CODE_REGEX.pattern + r'|depuis|\d{2}\.\d{2}\.\d{4})[^()\[\]]*[)\]]')
CODE_PREFIX_LABEL = re.compile(r'^\s*(?:' + diag.CODE_REGEX.pattern + r')\s*[-:–,]\s*')
CODE_SUFFIX_LABEL = re.compile(r'\s*[-:–,]\s*(?:' + diag.CODE_REGEX.pattern + r')\s*$')


def label_key(text: str) -> str:
    return diag.normalize_text(text)


def is_english(text: str) -> bool:
    words = set(diag.normalize_text(text).split())
    return bool(words & {'of', 'for', 'and', 'the'}) and not words & {'de', 'des', 'du', 'et', 'la', 'le'}


def normalize_label(raw, ctx) -> tuple:
    text = clean_spaces(raw)
    text = CODE_IN_PARENS.sub('', text)
    text = CODE_PREFIX_LABEL.sub('', text)
    text = CODE_SUFFIX_LABEL.sub('', text)
    text = clean_spaces(text).rstrip('.')
    if mostly_upper(text):
        text = ctx['vocab'].recase(text, keep_upper=ctx.get('acronyms', ()))
    corrections = []
    if ctx.get('france') and not is_english(text):
        text, corrections = ctx['vocab'].fix_typos(text)
    return text, label_key(text), corrections


def label_same(a: dict, b: dict) -> bool:
    return SequenceMatcher(None, a['cle'], b['cle']).ratio() >= LABEL_SIMILARITY_SAME


def label_compatible(a: dict, b: dict) -> bool:
    ka, kb = a['cle'], b['cle']
    if not ka or not kb:
        return True
    if SequenceMatcher(None, ka, kb).ratio() >= LABEL_SIMILARITY_COMPATIBLE:
        return True
    ta = set(ka.split()) - FRENCH_STOPWORDS
    tb = set(kb.split()) - FRENCH_STOPWORDS
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    if len(small) >= 2 and len(small & big) / len(small) >= 0.85:
        return True
    # un libellé anglais (ROR) face à un libellé français n'est pas un conflit
    return is_english(a['valeur']) != is_english(b['valeur'])


ACRONYM_PREFIX = re.compile(r'^(?:' + '|'.join(re.escape(p) for p in diag._CODE_PREFIXES) + r'|GRC|LABEX|EQUIPEX|IHU)'
                            r'(?:\s*\d{2,5})?\s*[-_ :]\s*(?=\S{2})', re.IGNORECASE)
ACRONYM_CODE_SUFFIX = re.compile(r'\s*[-_ /(]\s*(?:' + diag.CODE_REGEX.pattern + r')\)?\s*$')


def normalize_acronym(raw, ctx) -> tuple:
    text = clean_spaces(raw)
    text = ACRONYM_PREFIX.sub('', text)
    text = ACRONYM_CODE_SUFFIX.sub('', text)
    text = clean_spaces(text)
    return text, re.sub(r'[^A-Z0-9]', '', unidecode(text).upper()), []


def acronym_compatible(a: dict, b: dict) -> bool:
    ka, kb = a['cle'], b['cle']
    if not ka or not kb:
        return True
    if len(min(ka, kb, key=len)) >= 3 and (ka in kb or kb in ka):
        return True
    return len(ka) >= 4 and edit_distance_one(ka, kb)


def normalize_code(raw, ctx) -> tuple:
    text = clean_spaces(raw).upper()
    codes = diag.extract_codes([text])
    if len(codes) == 1:
        family, number = next(iter(codes))
        m = diag.CODE_REGEX.search(text)
        prefix = m.group(1).replace('_', '-') if m else family
        return f'{prefix} {number}', f'{family} {number}', []
    m = re.fullmatch(r'([A-Z]{1,6})[\s_-]*(\d{2,5})', text)
    if m:
        return f'{m.group(1)} {int(m.group(2))}', f'{m.group(1)} {int(m.group(2))}', []
    return text, text, []


def code_compatible(a: dict, b: dict) -> bool:
    """Même numéro, préfixe différent (FR 1739 / UAR 1739) : renouvellement ou changement de type."""
    na, nb = a['cle'].split(' ')[-1], b['cle'].split(' ')[-1]
    return na.isdigit() and na == nb


def normalize_url_value(raw, ctx) -> tuple:
    text = clean_spaces(raw).replace(' ', '')
    if not text:
        return '', '', []
    m = re.match(r'^([a-zA-Z]+)://([^/]+)(.*)$', text)
    if m:
        scheme, host, path = m.group(1).lower(), m.group(2).lower(), m.group(3)
    else:
        scheme, host, path = 'http', text.split('/')[0].lower(), text[len(text.split('/')[0]):]
    path = re.sub(r'/(index|accueil|home)\.(html?|php)$', '', path).rstrip('/')
    value = f'{scheme}://{host}{path}'
    _, key = diag.normalize_url(value)
    return value, key or '', []


def url_domain(key: str) -> str:
    return (key or '').split('/')[0]


URL_STOPWORDS = {'www', 'http', 'https', 'fr', 'com', 'org', 'eu', 'net', 'univ', 'cnrs', 'inrae', 'inria', 'inserm',
                 'html', 'php', 'index', 'recherche', 'research', 'labo', 'labos', 'lab', 'site', 'sites', 'en', 'fr'}


def url_tokens(key: str) -> set:
    return {w for w in re.split(r'[^a-z0-9]+', key or '') if len(w) >= 3 and w not in URL_STOPWORDS}


def url_compatible(a: dict, b: dict) -> bool:
    """Même domaine, sous-domaine, ou même nom court de la structure dans les deux adresses
    (upmc.fr/lrs et lrs.sorbonne-universite.fr : changement de domaine, pas un conflit)."""
    da, db = url_domain(a['cle']), url_domain(b['cle'])
    if not da or not db:
        return False
    if da == db or da.endswith('.' + db) or db.endswith('.' + da):
        return True
    sa = {w for w in url_tokens(a['cle']) if w not in url_tokens(da.split('.', 1)[-1])}
    sb = {w for w in url_tokens(b['cle']) if w not in url_tokens(db.split('.', 1)[-1])}
    return bool(sa & sb)


def normalize_postcode(raw, ctx) -> tuple:
    text = clean_spaces(str(raw))
    digits = re.sub(r'\D', '', text)
    if ctx.get('france') and len(digits) == 4:
        digits = '0' + digits
    if ctx.get('france') and len(digits) == 5:
        return digits, digits, []
    return text, text.upper(), []


def postcode_compatible(a: dict, b: dict) -> bool:
    """Même département ; la Corse (2A / 2B) est comparée en bloc (« 20000 » générique)."""
    da, db = diag.postcode_dep(a['cle']), diag.postcode_dep(b['cle'])
    corse = {'2A', '2B'}
    return da is not None and (da == db or {da, db} <= corse)


OVERSEAS = {'GP', 'MQ', 'GF', 'RE', 'YT', 'PM', 'NC', 'PF', 'WF', 'BL', 'MF', 'TF'}
COUNTRY_ALIASES = {'rep tcheque': 'CZ', 'republique tcheque': 'CZ', 'etats unis': 'US', 'usa': 'US',
                   'royaume uni': 'GB', 'grande bretagne': 'GB', 'coree du sud': 'KR', 'coree': 'KR',
                   'russie': 'RU', 'vietnam': 'VN', 'viet nam': 'VN', 'taiwan': 'TW', 'iran': 'IR',
                   'bolivie': 'BO', 'venezuela': 'VE', 'tanzanie': 'TZ', 'syrie': 'SY', 'laos': 'LA',
                   'moldavie': 'MD', 'macedoine': 'MK', 'palestine': 'PS', 'cote d ivoire': 'CI',
                   'rep dem du congo': 'CD', 'republique democratique du congo': 'CD', 'congo': 'CG', 'fed de russie': 'RU',
                   'federation de russie': 'RU', 'rep de coree': 'KR', 'rep pop de chine': 'CN',
                   'emirats arabes unis': 'AE', 'pays bas': 'NL', 'rep dominicaine': 'DO'}
_COUNTRY_NAMES = None


def country_names() -> dict:
    """Nom de pays normalisé (anglais, français) -> code ISO alpha-2."""
    global _COUNTRY_NAMES
    if _COUNTRY_NAMES is None:
        names = dict(COUNTRY_ALIASES)
        try:
            import gettext
            import pycountry
            fr = gettext.translation('iso3166-1', pycountry.LOCALES_DIR, languages=['fr'])
            for c in pycountry.countries:
                for attr in ('name', 'official_name', 'common_name'):
                    n = getattr(c, attr, None)
                    if n:
                        names.setdefault(diag.normalize_text(n), c.alpha_2)
                        names.setdefault(diag.normalize_text(fr.gettext(n)), c.alpha_2)
        except Exception:
            pass
        _COUNTRY_NAMES = names
    return _COUNTRY_NAMES


def normalize_country(raw, ctx) -> tuple:
    text = clean_spaces(raw)
    if len(text) == 2 and text.isalpha():
        return text.upper(), text.upper(), []
    if len(text) == 3 and text.isalpha():
        try:
            import pycountry
            found = pycountry.countries.get(alpha_3=text.upper())
            if found:
                return found.alpha_2, found.alpha_2, []
        except Exception:
            pass
    key = diag.normalize_text(text)
    names = country_names()
    iso = names.get(key)
    corrections = []
    if iso is None and key:
        match = get_close_matches(key, list(names), n=1, cutoff=0.85)
        if match:
            iso = names[match[0]]
            corrections.append(f'{text} -> {iso}')
    return (iso, iso, corrections) if iso else (text, text.upper(), [])


def country_compatible(a: dict, b: dict) -> bool:
    """La France et ses territoires d'outre-mer (GP, RE…)."""
    return {a['cle'], b['cle']} <= OVERSEAS | {'FR'}


def normalize_city_value(raw, ctx) -> tuple:
    """Nom officiel de la commune (France) ; sinon le nom en casse normale."""
    text = clean_spaces(raw)
    text = re.sub(r'\s+cedex\b.*$', '', text, flags=re.IGNORECASE)
    text = re.sub(r'\s+\d+\s*(e|er|ème|eme)?$', '', text).strip()
    name = diag.normalize_city(text)
    name = diag.PLACE_ALIASES.get(name, name)
    geo = ctx.get('geo')
    corrections = []
    if geo and ctx.get('france') and name:
        candidates = geo['index'].get(name)
        dep = ctx.get('dep')
        if not candidates:
            # faute de frappe : nom le plus proche dans le département, sinon en France
            pool = geo['names_by_dep'].get(dep) if dep else None
            match = get_close_matches(name, pool or geo['names'], n=1, cutoff=0.9)
            if match and match[0][0] == name[0]:
                candidates = geo['index'][match[0]]
                corrections.append(f'{text} -> {candidates[0]["nom"]}')
        if candidates:
            if dep and len(candidates) > 1:
                candidates = [c for c in candidates if c['dep'] == dep] or candidates
            if len({c['com'] for c in candidates}) == 1:
                c = candidates[0]
                return c['nom'], f"com:{c['com']}", corrections, c
            uus = {c['uu'] for c in candidates}
            if len(uus) == 1 and None not in uus:
                return candidates[0]['nom'], f'nom:{name}', corrections, {'uu': uus.pop()}
    if mostly_upper(text):
        text = '-'.join(w.capitalize() if len(w) > 2 or i == 0 else w.lower()
                        for i, w in enumerate(re.split(r'[\s-]+', text.lower())))
    return text, f'nom:{name}', corrections, None


def city_same(a: dict, b: dict) -> bool:
    return diag.normalize_city(a['valeur']) == diag.normalize_city(b['valeur'])


def city_compatible(a: dict, b: dict) -> bool:
    """Même unité urbaine (Grenoble / Saint-Martin-d'Hères), ou un nom inclus dans l'autre
    (Santiago / Santiago-de-Chile, Pontoise / Cergy-Pontoise)."""
    ua, ub = (a.get('_geo') or {}).get('uu'), (b.get('_geo') or {}).get('uu')
    if ua and ua == ub:
        return True
    na, nb = diag.normalize_city(a['valeur']).split(), diag.normalize_city(b['valeur']).split()
    small, big = (na, nb) if len(na) <= len(nb) else (nb, na)
    return bool(small) and (big[0:len(small)] == small or big[-len(small):] == small)


def address_streets(text: str) -> set:
    t = diag.normalize_text(text)
    streets = set()
    for num, kind, name in STREET_REGEX.findall(t):
        words = [w for w in name.split() if w not in FRENCH_STOPWORDS][0:2]
        if words:
            streets.add((int(num), ' '.join(words)))
    return streets


def normalize_address(raw, ctx) -> tuple:
    text = clean_spaces(raw)
    parts = [p.strip() for p in text.split(',') if p.strip()]
    city_keys = {diag.normalize_city(c) for c in ctx.get('cities', ()) if c}
    kept = []
    for p in parts:
        if re.fullmatch(r'\d{4,5}', p) or re.fullmatch(r'(cs|bp|cedex)\s*\d*', p, flags=re.IGNORECASE):
            continue
        if diag.normalize_city(p) in city_keys or re.search(r'\bcedex\b', p, flags=re.IGNORECASE):
            continue
        kept.append(ctx['vocab'].recase(p) if mostly_upper(p) and len(p) > 4 else p)
    value = ', '.join(kept)
    streets = address_streets(value)
    return value, diag.normalize_text(value), [], {'streets': streets}


def address_compatible(a: dict, b: dict) -> bool:
    """Une voie commune : même numéro, nom de voie identique ou proche (premier mot égal,
    ou une lettre d'écart) ; ou l'une des adresses sans voie reconnue (bâtiment, campus)."""
    sa, sb = (a.get('_geo') or {}).get('streets'), (b.get('_geo') or {}).get('streets')
    if not sa or not sb:
        return True
    for na, wa in sa:
        for nb, wb in sb:
            if na == nb and (wa.split()[0] == wb.split()[0]
                             or SequenceMatcher(None, wa, wb).ratio() >= 0.8):
                return True
    return False


def normalize_gps(raw, ctx) -> tuple:
    if isinstance(raw, dict):
        lat, lon = round(float(raw['latitude']), 5), round(float(raw['longitude']), 5)
        return {'latitude': lat, 'longitude': lon}, f'{lat},{lon}', []
    return raw, str(raw), []


def gps_distance_km(a: dict, b: dict) -> float:
    la, lb = a['valeur'], b['valeur']
    p1, p2 = math.radians(la['latitude']), math.radians(lb['latitude'])
    dl = math.radians(lb['longitude'] - la['longitude'])
    d = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(min(1.0, d)))


def gps_compatible(a: dict, b: dict) -> bool:
    try:
        return gps_distance_km(a, b) <= GPS_COMPATIBLE_KM
    except (KeyError, TypeError, ValueError):
        return False


def normalize_plain(raw, ctx) -> tuple:
    if not isinstance(raw, str):
        return raw, json.dumps(raw, sort_keys=True, ensure_ascii=False), []
    text = clean_spaces(raw)
    return text, text.upper(), []


def normalize_identifier(raw, ctx) -> tuple:
    text = re.sub(r'\s+', ' ', clean_spaces(str(raw)))
    return text, text.replace(' ', '').upper(), []


# champ -> (normalisation, compatibilité de deux valeurs normalisées différentes, regroupement fin)
NORMALIZERS = {
    'libelle_long_fr': (normalize_label, label_compatible, label_same),
    'libelle_long_en': (normalize_label, label_compatible, label_same),
    'acronyme': (normalize_acronym, acronym_compatible, None),
    'code_unite': (normalize_code, code_compatible, None),
    'site_web': (normalize_url_value, url_compatible, None),
    'code_postal': (normalize_postcode, postcode_compatible, None),
    'pays': (normalize_country, country_compatible, None),
    'localite': (normalize_city_value, city_compatible, city_same),
    'adresse': (normalize_address, address_compatible, None),
    'gps': (normalize_gps, gps_compatible, None),
    'idref': (normalize_identifier, None, None),
    'hal': (normalize_identifier, None, None),
    'isni': (normalize_identifier, None, None),
    'wikidata': (normalize_identifier, None, None),
}


# ---------------------------------------------------------------------------
# Contexte
# ---------------------------------------------------------------------------

def build_geo(geo_ref: Optional[dict]) -> Optional[dict]:
    if not geo_ref:
        return None
    names_by_dep = defaultdict(list)
    for name, communes in geo_ref.items():
        for dep in {c['dep'] for c in communes}:
            names_by_dep[dep].append(name)
    return {'index': geo_ref, 'names': list(geo_ref), 'names_by_dep': dict(names_by_dep)}


def build_vocabulary(raw_champs: list) -> Vocabulary:
    """Vocabulaire tiré des libellés et adresses en casse mixte de toutes les structures."""
    texts = []
    for champs in raw_champs:
        for name in ('libelle_long_fr', 'libelle_long_en', 'adresse', 'institut_cnrs_principal'):
            texts += [v['valeur'] for v in champs.get(name, []) if isinstance(v['valeur'], str)]
    return Vocabulary(texts)


def source_context(champs: dict, src: str, base: dict) -> dict:
    """Contexte d'une source pour une structure : pays, département, villes, sigles."""
    def of(name):
        return [v['valeur'] for v in champs.get(name, []) if src in v['sources']]
    countries = of('pays')
    deps = {diag.postcode_dep(p) for p in of('code_postal')} - {None}
    return dict(base,
                france=not countries or any(normalize_country(c, {})[1] in OVERSEAS | {'FR'} for c in countries),
                dep=deps.pop() if len(deps) == 1 else None,
                cities=of('localite'),
                acronyms=[a for v in champs.get('acronyme', []) for a in [v['valeur']] if isinstance(a, str)])


# ---------------------------------------------------------------------------
# Champ normalisé
# ---------------------------------------------------------------------------

def _priority(sources) -> tuple:
    return (-len(sources), min(SOURCE_PRIORITY.get(s, 9) for s in sources))


def _display_score(value, sources) -> tuple:
    text = value if isinstance(value, str) else ''
    return (not mostly_upper(text), has_accents(text), -min(SOURCE_PRIORITY.get(s, 9) for s in sources))


def normalize_field(name: str, raw_values: list, ctx_by_source: dict) -> dict:
    """
    raw_values : [{'valeur': brute, 'sources': [...]}] ->
    {'valeur', 'statut', 'valeurs': [{'valeur': normalisée, 'sources', 'brut': [...], 'corrections'?}]}
    """
    normalize, compatible, same = NORMALIZERS.get(name, (normalize_plain, None, None))
    items = []
    for v in raw_values:
        for src in v['sources']:
            res = normalize(v['valeur'], ctx_by_source.get(src) or ctx_by_source['_'])
            value, key, corrections = res[0], res[1], res[2]
            geo = res[3] if len(res) > 3 else None
            if value in (None, '') or key in (None, ''):
                continue
            items.append({'raw': v['valeur'], 'src': src, 'valeur': value, 'cle': key,
                          'corrections': corrections, '_geo': geo})

    # regroupement par clé, puis fusion des clés très proches (fautes de frappe, pluriels)
    groups = []
    for it in items:
        g = next((g for g in groups if g['cle'] == it['cle']
                  or (same and same(g['items'][0], it))), None)
        if g is None:
            g = {'cle': it['cle'], 'items': []}
            groups.append(g)
        g['items'].append(it)
    values = []
    for g in groups:
        sources = sorted({it['src'] for it in g['items']}, key=lambda s: SOURCE_PRIORITY.get(s, 9))
        best = max(g['items'], key=lambda it: _display_score(it['valeur'], [it['src']]))
        brut = {}
        for it in g['items']:
            k = json.dumps(it['raw'], sort_keys=True, ensure_ascii=False)
            e = brut.setdefault(k, {'valeur': it['raw'], 'sources': []})
            if it['src'] not in e['sources']:
                e['sources'].append(it['src'])
        entry = {'valeur': best['valeur'], 'sources': sources, 'brut': list(brut.values()),
                 'cle': g['cle'], '_geo': best['_geo']}
        corrections = sorted({c for it in g['items'] for c in it['corrections']})
        if corrections:
            entry['corrections'] = corrections
        values.append(entry)
    values.sort(key=lambda e: _priority(e['sources']))

    present = sorted({s for e in values for s in e['sources']}, key=lambda s: SOURCE_PRIORITY.get(s, 9))
    if not values:
        statut = None
    elif len(values) == 1:
        statut = 'accord' if len(present) > 1 else 'source_unique'
    elif len(present) == 1:
        statut = 'source_unique'
    elif name in NOT_COMPARABLE:
        statut = 'non_comparable'
    else:
        statut = 'variantes'
        for i, a in enumerate(present):
            for b in present[i + 1:]:
                va = [e for e in values if a in e['sources']]
                vb = [e for e in values if b in e['sources']]
                ok = any(x is y or (compatible and compatible(x, y)) for x in va for y in vb)
                if not ok:
                    statut = 'conflit'

    if statut in (None, 'conflit', 'non_comparable'):
        retained = None
    elif name in MULTI_VALUED:
        retained = [e['valeur'] for e in values]
    else:
        retained = values[0]['valeur']
    for e in values:
        e.pop('cle', None)
        e.pop('_geo', None)
    return {'valeur': retained, 'statut': statut, 'valeurs': values}


def normalize_champs(raw_champs: dict, base_ctx: dict) -> dict:
    ctx_by_source = {src: source_context(raw_champs, src, base_ctx) for src in diag.SOURCES_ORDER}
    ctx_by_source['_'] = dict(base_ctx, france=True, dep=None, cities=[], acronyms=[])
    return {name: normalize_field(name, values, ctx_by_source) for name, values in raw_champs.items()}
