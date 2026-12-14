"""Fill the course report template with this project's content.

    python build_deck.py            (needs python-pptx; reads ../output/ for the query results)

Input:  report/structured.pptx (the course template minus the instructions slide, plus appendix slides)
Output: report/DS4300-Project2-Report.pptx
"""

import copy
import csv
import json
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_TICK_LABEL_POSITION
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

HERE = Path(__file__).parent
OUT = HERE.parent / "output"
NAVY, ACCENT, GRAY, DARK = "1F3A5F", "3D5A80", "5B6472", "1A1F2B"

prs = Presentation(HERE / "structured.pptx")
S = list(prs.slides)


# ------------------------------------------------------------------ helpers

def shp(slide, name):
    return next(s for s in slide.shapes if s.name == name)


def fill(sh, items, size=None, fit_to=None):
    """Replace a text box's paragraphs, reusing its first/second paragraph formatting.

    items: list of str, or list of [(text, bold), ...] runs for one paragraph.
           A paragraph starting with ("-", ...) is rendered without a bullet.
    """
    body = sh.text_frame._txBody
    paras = body.findall(qn("a:p"))
    first, rest = copy.deepcopy(paras[0]), copy.deepcopy(paras[1] if len(paras) > 1 else paras[0])
    for p in paras:
        body.remove(p)
    for i, item in enumerate(items):
        p = copy.deepcopy(first if i == 0 else rest)
        runs = p.findall(qn("a:r"))
        proto = copy.deepcopy(runs[0])
        for r in runs:
            p.remove(r)
        for br in p.findall(qn("a:br")):
            p.remove(br)
        segs = [(item, False)] if isinstance(item, str) else list(item)
        ppr = p.find(qn("a:pPr"))
        if segs and segs[0][0] == "-":  # no-bullet paragraph
            segs = segs[1:]
            if ppr is not None:
                ppr.set("marL", "0")
                ppr.set("indent", "0")
                for b in ppr.findall(qn("a:buChar")):
                    ppr.remove(b)
                if ppr.find(qn("a:buNone")) is None:
                    ppr.append(ppr.makeelement(qn("a:buNone"), {}))
        if size and ppr is not None:
            ln = ppr.find(qn("a:lnSpc"))
            if ln is not None:
                ln.find(qn("a:spcPts")).set("val", str(int(size * 135)))
        end = p.find(qn("a:endParaRPr"))
        for text, bold in segs:
            r = copy.deepcopy(proto)
            rpr = r.find(qn("a:rPr"))
            if bold:
                rpr.set("b", "1")
                sf = rpr.find(qn("a:solidFill"))
                if sf is not None:
                    sf.find(qn("a:srgbClr")).set("val", DARK)
            if size:
                rpr.set("sz", str(int(size * 100)))
            r.find(qn("a:t")).text = text
            if end is not None:
                end.addprevious(r)
            else:
                p.append(r)
        if size and end is not None:
            end.set("sz", str(int(size * 100)))
        body.append(p)
    if fit_to is not None:  # stretch the text box down to the bottom of its dashed box
        sh.height = Emu(fit_to.top + fit_to.height - sh.top - Inches(0.15))


def set_text(sh, text):
    fill(sh, [text])


def fill_table(gf, rows, size=None, widths=None, row_h=0.3):
    """rows[0] is the header. Adds/removes table rows by copying the template's last row."""
    tbl = gf.table._tbl
    trs = tbl.findall(qn("a:tr"))
    while len(trs) < len(rows):
        tbl.append(copy.deepcopy(trs[-1]))
        trs = tbl.findall(qn("a:tr"))
    for tr in trs[len(rows):]:
        tbl.remove(tr)
    if widths:
        for gc, w in zip(tbl.find(qn("a:tblGrid")).findall(qn("a:gridCol")), widths):
            gc.set("w", str(int(Inches(w))))
    for r_i, (tr, values) in enumerate(zip(tbl.findall(qn("a:tr")), rows)):
        tr.set("h", str(int(Inches(row_h))))
        for tc, v in zip(tr.findall(qn("a:tc")), values):
            p = tc.find(qn("a:txBody")).find(qn("a:p"))
            for extra in tc.find(qn("a:txBody")).findall(qn("a:p"))[1:]:
                tc.find(qn("a:txBody")).remove(extra)
            runs = p.findall(qn("a:r"))
            for r in runs[1:]:
                p.remove(r)
            runs[0].find(qn("a:t")).text = str(v)
            if size:
                runs[0].find(qn("a:rPr")).set("sz", str(int(size * 100)))
                ln = p.find(qn("a:pPr")).find(qn("a:lnSpc"))
                if ln is not None:
                    ln.find(qn("a:spcPts")).set("val", str(int(size * 125)))
    if widths:
        gf.width = Inches(sum(widths))


def clone(slide, sh, left, top, width, height):
    """Copy a shape (keeps its styling) to a new position on the same slide."""
    el = copy.deepcopy(sh._element)
    slide.shapes._spTree.append(el)
    new = slide.shapes[-1]
    new._element.nvSpPr.cNvPr.set("id", str(max(s.shape_id for s in slide.shapes) + 1))
    new.left, new.top, new.width, new.height = Inches(left), Inches(top), Inches(width), Inches(height)
    return new


def page_numbers():
    for i, slide in enumerate(prs.slides, 1):
        for sh in slide.shapes:
            if sh.has_text_frame and sh.text_frame.text.strip().isdigit() and sh.left > Inches(10):
                sh.text_frame.paragraphs[0].runs[0].text = str(i)


def bar_chart(slide, x, y, w, h, cats, vals, number_format, title):
    data = CategoryChartData()
    data.categories = cats
    data.add_series(title, vals)
    gf = slide.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(x), Inches(y), Inches(w), Inches(h), data)
    ch = gf.chart
    ch.has_legend = False
    ch.has_title = True
    ch.chart_title.text_frame.text = title
    tp = ch.chart_title.text_frame.paragraphs[0]
    tp.runs[0].font.size, tp.runs[0].font.bold = Pt(11), True
    tp.runs[0].font.color.rgb = RGBColor.from_string(DARK)
    plot = ch.plots[0]
    plot.gap_width = 60
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format, dl.number_format_is_linked = number_format, False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size, dl.font.color.rgb = Pt(10), RGBColor.from_string(GRAY)
    ser = plot.series[0]
    ser.invert_if_negative = False
    for i, v in enumerate(vals):
        pt = ser.points[i]
        pt.format.fill.solid()
        pt.format.fill.fore_color.rgb = RGBColor.from_string(NAVY if v >= 0 else "9AA3AF")
    # PowerPoint draws a negative bar hollow unless each data point also says not to invert
    for dpt in ser._element.findall(qn("c:dPt")):
        dpt.find(qn("c:idx")).addnext(dpt.makeelement(qn("c:invertIfNegative"), {"val": "0"}))
    cat = ch.category_axis
    cat.tick_labels.font.size, cat.tick_labels.font.color.rgb = Pt(10), RGBColor.from_string(GRAY)
    cat.format.line.color.rgb = RGBColor.from_string("C9C9C8")
    cat.reverse_order = True
    cat.tick_label_position = XL_TICK_LABEL_POSITION.LOW  # labels stay left of negative bars
    val = ch.value_axis
    val.visible = False
    val.has_major_gridlines = False
    return gf


def read_csv(name):
    with open(OUT / "athena" / f"{name}.csv") as f:
        return list(csv.reader(f))


fmt = lambda n: f"{int(n):,}"  # noqa: E731
manifests = {m["dataset"]: m for m in json.load(open(sorted((OUT / "manifests").glob("*.json"))[-1]))}
silver = json.load(open(OUT / "silver_metrics.json"))
join = json.load(open(OUT / "join_report.json"))
load_date = silver["load_date"]
T = silver["tables"]

# ------------------------------------------------------------------ 1. title
s = S[0]
set_text(shp(s, "Text 1"), "Growth, Carbon, and Coastlines")
set_text(shp(s, "Text 2"), "Dataset pair: 10, Development Economics (World Development Indicators + REST Countries), plus Our World in Data CO₂")
set_text(shp(s, "Text 3"), "Team: Chigozirim Ike, Ugochi Onyejiaka")
set_text(shp(s, "Text 4"), "Date: December 14, 2026")
DATA_LINK = "https://drive.google.com/drive/folders/1KzmAXJ7VSJMwVcmuW8gt862HtRLmUs1O?usp=sharing"
DATA_LINK_TEXT = DATA_LINK.split("?")[0]  # shown text; ?usp=sharing only matters to Google
set_text(shp(s, "Text 7"), DATA_LINK_TEXT)
shp(s, "Text 7").text_frame.paragraphs[0].runs[0].hyperlink.address = DATA_LINK

# ------------------------------------------------------------------ 2. executive summary
s = S[1]
for name in ("Shape 3", "Shape 6"):  # shorter question boxes leave room for the pipeline summary
    shp(s, name).height = Inches(2.75)
shp(s, "Shape 9").top, shp(s, "Shape 9").height = Inches(4.61), Inches(1.77)
shp(s, "Text 10").top, shp(s, "Text 11").top = Inches(4.81), Inches(5.13)
r_region = read_csv("bq1_decoupling_by_region")[1:]
n_with_data = sum(int(r[1]) for r in r_region)
n_abs = sum(int(r[2]) for r in r_region)
gaps = read_csv("bq2_landlocked_neighbor_gaps")[1:]
gaps = [r for r in gaps if r[5] != ""]  # South Sudan has no WDI GDP for 2018-22
poorer = sum(1 for r in gaps if float(r[5]) < 0)
fill(shp(s, "Text 5"), [
    [("Since 2000, which countries grew GDP per capita while cutting CO₂ per capita, and how does that differ by region, income group, and OECD membership?", True)],
    f"{n_abs} of {n_with_data} countries did it (absolute decoupling). It's mostly a rich-country result: 89% of high-income OECD members vs. none of the low-income countries, and 76% of Europe vs. 12% of Africa.",
], fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    [("Do landlocked countries trail their coastal neighbours on GDP per capita, electricity access, and renewables, and do they emit less CO₂?", True)],
    f"Mostly yes. {poorer} of the {len(gaps)} landlocked countries with GDP data are poorer than their coastal neighbours (about −50% in Asia, −40% in Africa) and African ones have 18 points less electricity access, but they lean more on renewables and emit less CO₂ per person. Europe is the exception.",
], fit_to=shp(s, "Shape 6"))
fill(shp(s, "Text 11"), [
    "docker compose up starts Floci (emulated AWS), loads WDI and OWID into RDS Postgres and REST Countries into DocumentDB, copies all of it unchanged to S3 raw/, "
    "cleans it with Spark into 12 silver Iceberg tables, joins the three on ISO alpha-3 into 4 gold tables, and answers both questions with 6 Athena saved queries.",
], fit_to=shp(s, "Shape 9"))

# ------------------------------------------------------------------ 3. datasets + questions
s = S[2]
fill(shp(s, "Text 5"), [
    [("Pair: ", True), ("option 10, development economics. World Development Indicators bulk CSV (World Bank) and the REST Countries API (v5).", False)],
    [("Third dataset: ", True), ("Our World in Data, “CO₂ and Greenhouse Gas Emissions” (owid-co2-data.csv), github.com/owid/co2-data. One row per country per year, 1750–2025: CO₂ totals, per capita, per $ of GDP, energy use.", False)],
    [("Join key: ", True), ("OWID iso_code = WDI Country Code = REST codes.alpha_3. All three are ISO 3166-1 alpha-3 codes, so OWID joins directly to both original datasets.", False)],
    [("What each brings: ", True), ("WDI = economy (GDP, electricity, renewables, income group). REST = geography (region, landlocked, land borders, OECD membership). OWID = emissions.", False)],
], fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    [("BQ1 – Decoupling: ", True), ("Since 2000, which countries grew GDP per capita while cutting CO₂ per capita, and how does that differ by region, income group, and OECD membership?", False)],
    "Needs all three: GDP per capita in constant 2015 US$ (WDI) against CO₂ per capita (OWID), grouped by region and OECD membership (REST) and income group (WDI).",
    [("BQ2 – Landlocked: ", True), ("Do landlocked countries trail their coastal neighbours on GDP per capita, electricity access, and renewables, and do they emit less CO₂?", False)],
    "Needs all three: the landlocked flag and the borders array (REST) define who is compared with whom; WDI gives GDP, electricity access and renewable share; OWID gives CO₂ per capita and per $ of GDP.",
], fit_to=shp(s, "Shape 6"))

# ------------------------------------------------------------------ 4. architecture
s = S[3]
set_text(shp(s, "Text 5"), "Everything runs in Docker. Floci emulates the AWS services (S3, Glue, Athena, RDS, DocumentDB); Spark 3.5 + Iceberg 1.9 run in the pipeline container.")
boxes = {
    "Text 6": ["Source systems", "RDS Postgres: WDI, OWID", "DocumentDB: REST Countries"],
    "Text 7": ["S3 raw/ (Bronze)", "ds4300-lake/raw/", "<dataset>/<date>/", "Parquet + JSON Lines"],
    "Text 8": ["Spark cleaning", "types, flatten + explode, key normalization, dedupe"],
    "Text 9": ["Iceberg tables", "silver: 12 tables", "gold: 4 tables", "s3://warehouse/"],
    "Text 10": ["Glue and Athena", "Glue Iceberg REST catalog", "6 saved queries"],
}
for name, lines in boxes.items():
    b = shp(s, name)
    fill(b, [[(lines[0], True)]] + [[("-", False), (t, False)] for t in lines[1:]], size=10)
    b.top, b.height = Inches(2.95), Inches(1.8)
for img in [sh for sh in s.shapes if sh.name.startswith("Image")]:
    img.top = Inches(3.74)
cap = clone(s, shp(s, "Text 5"), 1.12, 5.05, 11.31, 1.2)
fill(cap, [
    [("Containers: ", True), ("floci (AWS emulator) → sources (one-shot: create RDS + DocumentDB, load the files) → pipeline (one-shot Spark container).", False)],
    [("Jobs in the pipeline container: ", True), ("extract_to_bronze.py → bronze_to_silver.py → silver_to_gold.py → serve_athena.py → validate.py", False)],
], size=11)

# ------------------------------------------------------------------ 5. data access
s = S[4]
fill(shp(s, "Text 5"), [
    [("Link: ", True), (DATA_LINK_TEXT, False)],
    [("WDI_CSV.zip ", True), ("(~282 MB): World Bank bulk download", False)],
    [("owid-co2-data.csv ", True), ("(~15 MB): Our World in Data", False)],
    [("restcountries_v5.json ", True), ("(~0.7 MB): the 254 countries we pulled from the API (3 requests)", False)],
    [("Where they go: ", True), ("all three in data/source/ inside the repo (e.g. data/source/WDI_CSV.zip). data/source/ is git-ignored.", False)],
    "If a file is missing, the sources container downloads WDI and OWID itself; REST Countries then needs an API key (below).",
], fit_to=shp(s, "Shape 3"))
shp(s, "Text 5").text_frame.paragraphs[0].runs[1].hyperlink.address = DATA_LINK
fill(shp(s, "Text 8"), [
    [("Before: ", True), ("Docker Desktop running with ~8 GB of memory, and the three files in data/source/. No API key is needed when restcountries_v5.json is there; otherwise copy .env.example to .env and set RESTCOUNTRIES_API_KEY (free key from restcountries.com).", False)],
    [("Run: ", True), ("docker compose up --build", False)],
    [("Time: ", True), ("about 2–3 minutes from a clean start (134 s measured on a MacBook); building the images the first time adds a few minutes.", False)],
    [("Result: ", True), ("docker compose up creates RDS and DocumentDB, loads the sources, then runs extract → silver → gold → Athena → validation and writes everything under output/. No steps by hand. Floci stays up afterwards for poking around; docker compose down stops it.", False)],
], fit_to=shp(s, "Shape 6"))
set_text(shp(s, "Text 9"), "Course staff: download the three files from the shared folder into data/source/ before running.")

# ------------------------------------------------------------------ 6. source systems
s = S[5]
shp(s, "Shape 3").height = Inches(2.45)
shp(s, "Shape 5").top, shp(s, "Shape 5").height = Inches(4.31), Inches(2.07)
shp(s, "Text 6").top, shp(s, "Text 7").top = Inches(4.51), Inches(4.83)
fill_table(shp(s, "Table 0"), [
    ["Dataset", "Source system", "Why this system", "Baseline count"],
    ["WDI indicators (WDICSV.csv)", "RDS Postgres (devecon-db)", "Fixed-schema table; Spark reads it over JDBC like the class lab", "398,468 rows"],
    ["WDI countries (WDICountry.csv)", "RDS Postgres (devecon-db)", "Small lookup (region, income group) next to the indicators", "265 rows"],
    ["REST Countries v5 (JSON)", "DocumentDB (countries-docdb)", "Nested objects and arrays stay whole; no schema up front", "254 documents"],
    ["OWID CO₂ (third dataset)", "RDS Postgres (devecon-db)", "Flat CSV, one row per country-year: fits a table", "56,269 rows"],
], size=10.5, widths=[2.75, 2.35, 4.47, 1.5], row_h=0.3)
fill(shp(s, "Text 7"), [
    "From the WDI zip we loaded WDICSV.csv and WDICountry.csv only; the footnote and series-metadata files aren't needed for our questions.",
    "Column names were converted to snake_case on load (“Country Code” → country_code) because Spark's Parquet writer rejects spaces. Year columns stay “1960”…“2025” as DOUBLE; empty cells become NULL.",
    "REST Countries retired its v3.1 API during the project, so we moved to v5: free API key, 3 paged requests of 100, heavy branches (translations, flags, leader photos) left out.",
    "The extract job connects as a read-only etluser (SELECT only), same least-privilege setup as the class lab. Counts come from output/baseline_counts.json.",
], size=11, fit_to=shp(s, "Shape 5"))

# ------------------------------------------------------------------ 7. extract to bronze
s = S[6]
fill(shp(s, "Text 5"), [
    "jobs/extract_to_bronze.py (PySpark + boto3 + pymongo).",
    "Postgres tables: Spark JDBC as etluser; the host comes from the RDS API (describe_db_instances), not hard-coded.",
    "DocumentDB: pymongo find(), sorted by _id, written back one document per line.",
    "Rerun: it's stage 1 of docker compose up, or on its own: docker compose run --rm pipeline spark-submit jobs/extract_to_bronze.py",
], size=11, fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    f"s3://ds4300-lake/raw/wdi_data/{load_date}/, raw/wdi_country/{load_date}/, raw/owid_co2/{load_date}/, raw/restcountries/{load_date}/countries.jsonl",
    "Parquet for the 3 tables: keeps the source column types, compressed (199 MB CSV → one Parquet file), and Spark reads it natively.",
    "JSON Lines for the documents: keeps every nested field exactly as stored, and one-document-per-line lets Spark split it.",
], size=11, fit_to=shp(s, "Shape 6"))
fill(shp(s, "Text 11"), [
    "Each folder gets a _manifest.json: source system, extract start/finish (UTC), file names, source and landed row counts. Copies go to output/manifests/.",
    "Counts match Step 2 for all four: " + ", ".join(fmt(manifests[d]["landed_row_count"]) for d in ["wdi_data", "wdi_country", "owid_co2", "restcountries"]) + ". The job fails if any don't. Full manifests: Appendix A.",
], size=11, fit_to=shp(s, "Shape 9"))
fill(shp(s, "Text 14"), [
    "The load date is part of the path. Before writing, the job deletes that day's folder, and Spark writes with mode(\"overwrite\"), so a second run the same day replaces the first instead of adding to it.",
    "Tested: a second run reported 3 old objects replaced per table and still exactly one data file per dataset. A new day gets a new folder, so older loads are kept.",
], size=11, fit_to=shp(s, "Shape 12"))

# ------------------------------------------------------------------ 8. silver
s = S[7]
fill(shp(s, "Text 5"), [
    "Every column cast explicitly: WDI year → INT, value → DOUBLE; OWID's 76 metrics → DOUBLE; REST read with a declared Spark schema.",
    f"WDI is wide (one column per year): 66 year columns unpivoted with stack(), empty cells dropped → {fmt(T['silver.wdi_values'])} rows.",
    "Flattened: names.common, codes.*, area.kilometers, classification.*, memberships map → is_oecd, is_eu, is_g20 …",
    f"Child tables: borders {T['silver.country_borders']}, languages {T['silver.country_languages']}, currencies {T['silver.country_currencies']}, timezones {T['silver.country_timezones']}, continents {T['silver.country_continents']}, capitals {T['silver.country_capitals']}, Gini by year {T['silver.country_gini']} (a map keyed by year).",
], size=10.5, fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    "ISO3 in all three: strip whitespace (incl. non-breaking spaces), upper-case, empty → NULL. 4 REST places have no code (Abkhazia, Northern Cyprus, Somaliland, South Ossetia).",
    "Diacritics: an ASCII name_key (São Tomé and Príncipe → SAOTOMEANDPRINCIPE) to re-check codes that fail to join.",
    "Leading zeros: REST ccn3 padded back to 3 digits (Afghanistan = 004); blanks stay NULL instead of becoming 000.",
], size=10.5, fit_to=shp(s, "Shape 6"))
removed = sum(v["exact_duplicates_removed"] for v in silver.values() if isinstance(v, dict) and "rows_in" in v)
flagged = sum(v["rows_flagged_duplicate_key"] for v in silver.values() if isinstance(v, dict) and "rows_in" in v)
fill(shp(s, "Text 11"), [
    "Exact duplicates: dropDuplicates(). Conflicting duplicates: a window count on each table's natural key sets is_duplicate_key, and gold skips flagged rows.",
    f"Removed {removed} exact duplicates, all in REST child arrays (borders 2, timezones 3, languages 1, currencies 1, continents 1): repeated entries inside one country's arrays.",
    f"Flagged {flagged}. The source tables themselves had none.",
], size=10.5, fit_to=shp(s, "Shape 9"))
fill(shp(s, "Text 14"), [
    f"silver.wdi_values {fmt(T['silver.wdi_values'])} · silver.wdi_indicators {fmt(T['silver.wdi_indicators'])} · silver.wdi_countries {T['silver.wdi_countries']}",
    f"silver.owid_co2 {fmt(T['silver.owid_co2'])} · silver.countries {T['silver.countries']}",
    "+ the 7 REST child tables listed on the left. All Iceberg format v2, in Glue database silver (s3://warehouse/silver).",
], size=10.5, fit_to=shp(s, "Shape 12"))

# ------------------------------------------------------------------ 9. gold
s = S[8]
rw, ro, wo = join["restcountries_vs_wdi"], join["restcountries_vs_owid"], join["wdi_vs_owid"]
ex = join["excluded_aggregates"]
fill(shp(s, "Text 5"), [
    "All joins use ISO alpha-3: countries.iso3 = wdi_countries.country_code = owid_co2.iso_code.",
    f"Inner joins pick the {join['countries_in_all_three']} countries present in all three, since both questions need every dataset.",
    "That list × years 2000–2024 is LEFT joined to the WDI and OWID values, so a missing value is a NULL, not a lost row.",
    "BQ2 joins silver.country_borders to the profiles on both ends of each border.",
], size=10.5, fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    f"REST↔WDI: {rw['restcountries_only_count']} REST-only (territories like Åland, Guadeloupe, Taiwan, Vatican; 4 with no code), {rw['wdi_only_count']} WDI-only (CHI Channel Islands, XKX Kosovo).",
    f"REST↔OWID: {ro['restcountries_only_count']} REST-only, {ro['owid_only_count']} OWID-only.",
    f"WDI↔OWID: {wo['wdi_only_count']} WDI-only (US territories, Gibraltar, Isle of Man), {wo['owid_only_count']} OWID-only (French overseas departments, Taiwan, Vatican).",
    f"By design: {ex['wdi_aggregate_economies']} WDI aggregates ({fmt(ex['wdi_value_rows_for_aggregates'])} values) and {fmt(ex['owid_rows_without_iso_code'])} OWID rows with no ISO code (World, Africa…).",
    "Why: each source has its own idea of a “country”. Kosovo has no official ISO code: REST uses UNK, WDI uses XKX (our name check caught it). Lists: Appendix D.",
], size=9.5, fit_to=shp(s, "Shape 6"))
fill(shp(s, "Text 11"), [
    [("gold.country_year_metrics", True), (": one country in one year (2000–2024): GDP pc, population, electricity, renewables, CO₂. Base for both.", False)],
    [("gold.country_decoupling", True), (": one country: GDP pc and CO₂ pc change from 2000 to its latest year + status. BQ1.", False)],
    [("gold.country_profile", True), (": one country: 2018–22 averages + landlocked and neighbour counts. BQ2.", False)],
    [("gold.landlocked_neighbor_pairs", True), (": one land border between a landlocked country and a coastal neighbour. BQ2.", False)],
], size=10, fit_to=shp(s, "Shape 9"))

# ------------------------------------------------------------------ 10. validation
s = S[9]
fill_table(shp(s, "Table 0"), [
    ["Dataset", "Raw", "Clean", "Differences explained"],
    ["wdi_data", "398,468", f"{fmt(T['silver.wdi_values'])} (wdi_values)", "Unpivot: 398,468 rows × 66 years = 26.3M cells; only the non-empty ones are kept"],
    ["wdi_country", "265", f"{T['silver.wdi_countries']}", "None (48 are aggregates, kept and flagged is_aggregate)"],
    ["restcountries", "254", f"{T['silver.countries']} (+7 child tables)", "None in countries; 8 exact duplicates removed from child arrays"],
    ["owid_co2 (third)", "56,269", f"{fmt(T['silver.owid_co2'])}", "None (7,963 aggregate rows kept and flagged)"],
], size=10, widths=[1.7, 1.2, 2.6, 5.57], row_h=0.25)
import re  # noqa: E402
vr = (OUT / "validation_report.md").read_text()
gold_counts = {}
for name, n in re.findall(r"\| gold\.(\w+) \| [^|]+ \| (\d+) \|", vr):
    gold_counts.setdefault(name, int(n))  # first match is the curated row-count table, not the key checks
fill_table(shp(s, "Table 1"), [
    ["Curated table", "Built from", "Rows", "Expected rows and why"],
    ["country_year_metrics", "countries ⋈ wdi ⋈ owid", fmt(gold_counts["country_year_metrics"]), f"{join['countries_in_all_three']} countries × 25 years"],
    ["country_decoupling", "country_year_metrics", fmt(gold_counts["country_decoupling"]), "one per shared country"],
    ["country_profile", "metrics + borders", fmt(gold_counts["country_profile"]), "one per shared country"],
    ["landlocked_neighbor_pairs", "borders + profile", fmt(gold_counts["landlocked_neighbor_pairs"]), "landlocked–coastal border pairs"],
], size=9, widths=[1.95, 1.75, 0.6, 2.05], row_h=0.23)
fill(shp(s, "Text 9"), [
    "All 4 gold tables: 0 NULL join keys.",
    "Unique where expected: (iso3, year), iso3, iso3, (landlocked_iso3, neighbor_iso3). Rows = distinct keys in every table: PASS.",
    "jobs/validate.py runs both checks on every docker compose up; full output in output/validation_report.md.",
], size=10.5, fit_to=shp(s, "Shape 7"))

# ------------------------------------------------------------------ 11. traces
s = S[10]
trace = {
    "Text 5": ("CAN – Canada", [
        "Source: DocumentDB doc names.common “Canada”, landlocked false. RDS wdi_data row NY.GDP.PCAP.KD, column “2020” = 42,366.17. owid_co2 2020: co2_per_capita 13.715.",
        f"S3 raw: same doc line in countries.jsonl; same values in raw/wdi_data and raw/owid_co2 Parquet ({load_date}).",
        "Clean: silver.wdi_values (CAN, NY.GDP.PCAP.KD, 2020, 42366.17); silver.owid_co2 13.715; silver.countries landlocked = false.",
        "Curated: country_year_metrics CAN 2020 = 42,366.17 / 13.715. country_decoupling: absolute decoupling (GDP +18.9%, CO₂ −26.1%).",
    ]),
    "Text 8": ("NPL – Nepal (landlocked)", [
        "Source: DocumentDB landlocked true, borders [CHN, IND]. wdi_data “2020” = 1,031.54. owid_co2 2020: 0.552.",
        "S3 raw: identical in countries.jsonl and the two Parquet folders.",
        "Clean: silver.countries landlocked = true; silver.country_borders has NPL→CHN and NPL→IND; wdi_values 1031.54; owid_co2 0.552.",
        "Curated: country_year_metrics NPL 2020 = 1,031.54 / 0.552; 2 rows in landlocked_neighbor_pairs; decoupling: coupled growth (+115.6% / +333.3%).",
    ]),
    "Text 11": ("STP – São Tomé and Príncipe", [
        "Source: DocumentDB “São Tomé and Príncipe” (accents); WDI and OWID say “Sao Tome and Principe”. wdi_data “2020” = 1,430.84; owid_co2 0.657.",
        "S3 raw: unchanged, accents included.",
        "Clean: both names get name_key SAOTOMEANDPRINCIPE; the ISO3 key STP matches in all three anyway.",
        "Curated: country_year_metrics STP 2020 = 1,430.84 / 0.657, name kept as “São Tomé and Príncipe”; decoupling: coupled growth (+43.1% / +81.5%).",
    ]),
}
heads = {"Text 5": "Text 4", "Text 8": "Text 7", "Text 11": "Text 10"}
boxes = {"Text 5": "Shape 3", "Text 8": "Shape 6", "Text 11": "Shape 9"}
for body_name, (title, lines) in trace.items():
    set_text(shp(s, heads[body_name]), title)
    fill(shp(s, body_name), [[("Key value: ", True), (title.split(" ")[0], False)]] + lines,
         size=9.5, fit_to=shp(s, boxes[body_name]))

# ------------------------------------------------------------------ 12. athena
s = S[11]
fill(shp(s, "Text 5"), [
    "Glue database gold: country_year_metrics, country_decoupling, country_profile, landlocked_neighbor_pairs (and database silver with the 12 clean tables).",
    "How: Spark's glue catalog points at Glue's Iceberg REST endpoint, so writeTo(…).create() registers each table in the Glue Data Catalog as it is written. No crawler.",
    "serve_athena.py confirms it with glue.get_tables() and saves the list to output/glue_catalog.json.",
], size=11, fit_to=shp(s, "Shape 3"))
fill(shp(s, "Text 8"), [
    "6 saved queries, created with athena.create_named_query() and run by serve_athena.py (results in output/athena/*.csv):",
    [("bq1_decoupling_leaders", True), (": top 15 absolute decouplers. WHERE decoupling_status = 'absolute decoupling' ORDER BY gdp_pc_change_pct DESC", False)],
    [("bq1_decoupling_by_region", True), (": status counts per region. count_if(decoupling_status = 'absolute decoupling') … GROUP BY region", False)],
    [("bq1_decoupling_by_income_oecd", True), (": the same split by income group and OECD membership.", False)],
    [("bq2_landlocked_vs_coastal", True), (": 2018–22 averages, landlocked vs coastal. GROUP BY CASE WHEN landlocked …", False)],
    [("bq2_landlocked_neighbor_gaps", True), (": each landlocked country vs. the average of its coastal neighbours. avg(landlocked_…) / avg(neighbor_…) − 1", False)],
    [("bq2_neighbor_gap_summary", True), (": the gaps rolled up by region.", False)],
    "Why saved queries, not views: Floci's Athena runs on DuckDB and doesn't keep CREATE VIEW between queries. The SQL only uses functions both Athena and DuckDB have. Full SQL: Appendix B and C.",
], size=10, fit_to=shp(s, "Shape 6"))

# ------------------------------------------------------------------ 13. findings
s = S[12]
reg_sorted = sorted(r_region, key=lambda r: -float(r[6]))
bar_chart(s, 1.05, 2.2, 5.4, 1.85, [r[0] for r in reg_sorted], [float(r[6]) for r in reg_sorted],
          '0"%"', "% of countries with absolute decoupling (since 2000)")
ans1 = clone(s, shp(s, "Text 5"), 1.19, 4.05, 5.25, 1.15)
fill(ans1, [
    [("Answer: ", True), (f"{n_abs} of {n_with_data} countries grew GDP per capita while cutting CO₂ per capita, led by Uzbekistan, Romania, Bulgaria, Poland and Ireland. It tracks wealth: 89% of high-income OECD countries, 18% of upper-middle non-OECD, 0 low-income. Africa and Asia mostly grew GDP and CO₂ together.", False)],
    [("-", False), ("Queries: bq1_decoupling_by_region, bq1_decoupling_by_income_oecd", False)],
], size=10)
summary = read_csv("bq2_neighbor_gap_summary")[1:]
summary = sorted(summary, key=lambda r: float(r[3]))
bar_chart(s, 6.91, 2.2, 5.4, 1.85, [f"{r[0]} ({r[1]})" for r in summary], [float(r[3]) for r in summary],
          '+0"%";-0"%"', "GDP per capita gap vs. coastal neighbours, by region (n)")
lv = {r[0]: r for r in read_csv("bq2_landlocked_vs_coastal")[1:]}
ans2 = clone(s, shp(s, "Text 8"), 7.05, 4.05, 5.25, 1.15)
fill(ans2, [
    [("Answer: ", True), (f"Yes outside Europe: {poorer} of {len(gaps)} landlocked countries with GDP data are poorer than their coastal neighbours. On average landlocked countries have less electricity access ({lv['landlocked'][3]}% vs {lv['coastal'][3]}%) but more renewables ({lv['landlocked'][4]}% vs {lv['coastal'][4]}%) and less CO₂ per person ({lv['landlocked'][5]} t vs {lv['coastal'][5]} t).", False)],
    [("-", False), ("Queries: bq2_neighbor_gap_summary, bq2_landlocked_vs_coastal", False)],
], size=10)
for name in ("Text 5", "Text 8"):  # the answers above were cloned from these; the originals sat under the chart titles
    shp(s, name)._element.getparent().remove(shp(s, name)._element)
fill(shp(s, "Text 11"), [
    "OWID CO₂ is territorial, so countries that import their manufactured goods look cleaner than they are. BQ1 compares two single years. 11 of the 206 shared countries lacked data for BQ1, "
    "and territories plus Kosovo drop out at the join. South Sudan has no GDP data for 2018–22. Averages are unweighted by population, and BQ2 only counts land borders.",
], size=10, fit_to=shp(s, "Shape 9"))

# ------------------------------------------------------------------ 14-18. appendix
s = S[13]
set_text(shp(s, "Text 4"), "Contents")
fill(shp(s, "Text 5"), [
    "Appendix A: Dataset manifests (Step 3)",
    "Appendix B: Athena saved queries, BQ1 SQL (Step 7)",
    "Appendix C: Athena saved queries, BQ2 SQL (Step 7)",
    "Appendix D: Keys that failed to join (Step 5)",
])
set_text(shp(s, "Text 6"), "The full validation report (all counts and traces) is generated at output/validation_report.md on every run.")


def appendix(slide, label, title, heading, lines, size, mono=False):
    set_text(shp(slide, "Text 1"), label)
    set_text(shp(slide, "Text 2"), title)
    set_text(shp(slide, "Text 4"), heading)
    body = shp(slide, "Text 5")
    fill(body, lines, size=size, fit_to=shp(slide, "Shape 3"))
    if mono:
        for r in body._element.iter(qn("a:rPr")):
            for tag in ("a:latin", "a:ea", "a:cs"):
                el = r.find(qn(tag))
                if el is not None:
                    el.set("typeface", "Courier New")
    shp(slide, "Text 6")._element.getparent().remove(shp(slide, "Text 6")._element)


lines = []
for d in ["wdi_data", "wdi_country", "owid_co2", "restcountries"]:
    m = manifests[d]
    lines.append([(f"{d}: ", True), (m["source_system"], False)])
    lines.append([("-", False), (f"    {m['s3_prefix']}  ·  {m['format']}  ·  {m['extract_started_utc']} → {m['extract_finished_utc']}  ·  "
                                f"source {fmt(m['source_row_count'])} / landed {fmt(m['landed_row_count'])}  ·  match {m['counts_match']}", False)])
    lines.append([("-", False), (f"    files: {', '.join(m['files'])}", False)])
appendix(S[14], "APPENDIX A", "Dataset Manifests", f"From s3://ds4300-lake/raw/<dataset>/{load_date}/_manifest.json", lines, 10)

import ast  # noqa: E402
src = (HERE.parent / "jobs" / "serve_athena.py").read_text()
queries = ast.literal_eval(src[src.index("QUERIES = {") + len("QUERIES = "): src.index("\n}\n", src.index("QUERIES = {")) + 2])


def sql_lines(names):
    out = []
    for n in names:
        out.append([("-", False), (f"-- {n}", True)])
        for ln in queries[n][1].splitlines():
            pad = len(ln) - len(ln.lstrip())
            out.append([("-", False), (" " * ((pad + 1) // 2) + ln.lstrip(), False)])  # half indent so fewer lines wrap
    return out


def tighten(sh):
    """No space between SQL lines beyond the line height."""
    for ppr in sh._element.iter(qn("a:pPr")):
        for tag in ("a:spcBef", "a:spcAft"):
            for el in ppr.findall(qn(tag)):
                ppr.remove(el)


def sql_slide(slide, label, title, left, right):
    """Two columns of SQL so the longer queries fit on one slide."""
    appendix(slide, label, title, "From jobs/serve_athena.py", sql_lines(left), 7.5, mono=True)
    body = shp(slide, "Text 5")
    body.width = Inches(5.5)
    col2 = clone(slide, body, 6.85, body.top / 914400, 5.5, body.height / 914400)
    fill(col2, sql_lines(right), size=7.5)
    tighten(body)
    tighten(col2)


names = list(queries)
sql_slide(S[15], "APPENDIX B", "Athena Saved Queries: BQ1", names[0:2], names[2:3])
sql_slide(S[16], "APPENDIX C", "Athena Saved Queries: BQ2", names[3:5], names[5:6])

dl = []
for k, label in [("restcountries_vs_wdi", "REST Countries vs WDI"), ("restcountries_vs_owid", "REST Countries vs OWID"), ("wdi_vs_owid", "WDI vs OWID")]:
    for side, v in join[k].items():
        if isinstance(v, list):
            names = ", ".join(f"{d['code'] or '(none)'} {d['name']}" for d in v) or "none"
            dl.append([(f"{label}, {side.replace('_', ' ')} ({len(v)}): ", True), (names, False)])
dl.append([(f"Same country, different code: ", True), (", ".join(f"{r['name']} ({r['code_a']} vs {r['code_b']})" for r in join["unmatched_codes_with_same_name"]), False)])
appendix(S[17], "APPENDIX D", "Keys That Failed to Join", "From output/join_report.json", dl, 8.5)

page_numbers()
prs.save(HERE / "DS4300-Project2-Report.pptx")
print("saved", HERE / "DS4300-Project2-Report.pptx")
