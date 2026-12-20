#!/usr/bin/env python3
"""
Warhammer Tone Pro Paint Data Generator

Generates the Games Workshop Warhammer Tone Pro range (released 24 October 2026)
from static data. The range is 30 colour families, each sold as five numbered
tones (1 = darkest, 5 = lightest), for 150 paints in 12 ml pots.

Hex values are FauxHammer's samples of Games Workshop's published Tone Pro colour
charts ("The Ultimate Guide To Warhammer Tone Pro", last modified 2026-10-10):
https://www.fauxhammer.com/reviews/paints/ultimate-guide-warhammer-tone-pro/
They are chart samples, not measurements of wet paint. (warhammer.com shows
Tone Pro pots as photos, not the SVG swatches the Citadel scraper samples.)

Names, SKUs, product URLs and the £4.10 price come from the warhammer.com en-GB
shop listing (checked 2026-12-20). Each family's five tones have consecutive
SKUs, so only tone 1's SKU is stored. Product URLs follow the shop's slug
pattern: /en-GB/shop/Tone-Pro-<Name-With-Hyphens>-<tone>.

The two mediums (Shading Medium, Blending Medium) have no swatch and are not
included.

Usage:
    python citadel_tone_pro_generator.py [--output-dir DIR]

    # Cross-check the table against a warhammer.com HAR (search "tone pro",
    # press "Show more" until every pot is listed, then save the HAR).
    # Reports wrong SKUs and pots missing from the table; writes nothing.
    python citadel_tone_pro_generator.py --check-har warhammer.har

Output format matches the standard paint database schema.
"""

import argparse
import json
import re
import sys
from pathlib import Path

PRICE_GBP = 4.10
SHOP_URL = "https://www.warhammer.com/en-GB/shop/"
NAME_PREFIX = "Tone Pro: "

# (family name, colourRange, tone 1 SKU, [tone 1 .. tone 5 hex])
# 1 = darkest, 5 = lightest. Tone n's SKU is tone 1's SKU + (n - 1).
TONE_PRO_FAMILIES = [
    ("Carmine Blades", "Red", 99189961276, ["#3C262A", "#5B3539", "#750019", "#910022", "#C64D50"]),
    ("Bloodtoof Red", "Red", 99189961281, ["#581E16", "#94001E", "#AD072B", "#D60020", "#EF353C"]),
    ("Chotec Orange", "Orange", 99189961291, ["#93150B", "#B82F2D", "#E04A33", "#F56230", "#F78030"]),
    ("Ta'unar Ochre", "Orange", 99189961296, ["#BB5528", "#D27144", "#E78344", "#EA9B6B", "#E9B06E"]),
    ("Khemri Sands", "Yellow", 99189961221, ["#6C4B12", "#8D5E06", "#B1791E", "#CF8400", "#DC9A00"]),
    ("Hawkshroud Yellow", "Yellow", 99189961301, ["#F69113", "#FBA200", "#FEBB00", "#FFD300", "#FDE07E"]),
    ("Megaboss Yellow", "Yellow", 99189961306, ["#F9AD00", "#F8CE00", "#FFE440", "#F8E85F", "#FFF175"]),
    ("Plague Toad Venom", "Green", 99189961311, ["#49892D", "#549B32", "#80C234", "#9CC829", "#C8D600"]),
    ("Kruleboyz Green", "Green", 99189961316, ["#4A7D36", "#627F3C", "#7A823F", "#939859", "#AEB16C"]),
    ("Lustria Green", "Green", 99189961331, ["#004816", "#006929", "#007931", "#34AD40", "#4EB33F"]),
    ("Kasrkin Green", "Green", 99189961336, ["#001B1B", "#1F4530", "#40713C", "#678E55", "#86A978"]),
    ("Hierotek Green", "Green", 99189961341, ["#00321C", "#00542D", "#006A2E", "#00894E", "#00B681"]),
    ("Green Morkshroom", "Green", 99189961346, ["#143230", "#004F48", "#006458", "#007B6D", "#37AC83"]),
    ("Seraphon Blue", "Blue", 99189961356, ["#002F34", "#004650", "#006874", "#008D92", "#00B7B9"]),
    ("Craventhrone Cloak", "Blue", 99189961361, ["#08232E", "#12373E", "#164858", "#41717D", "#598A8E"]),
    ("Stormwolf Blue", "Blue", 99189961371, ["#233F55", "#405568", "#54697D", "#6E95A4", "#87AFB9"]),
    ("Scinari Blue", "Blue", 99189961376, ["#004789", "#005895", "#006C9A", "#0088BB", "#009AB9"]),
    ("Blue Gorkshroom", "Blue", 99189961381, ["#002356", "#004487", "#0057A3", "#006CAD", "#007BB2"]),
    ("Ultramar Blue", "Blue", 99189961386, ["#001A42", "#0F3062", "#0D4F88", "#436CA1", "#6D9ECF"]),
    ("Shalaxi Violet", "Purple", 99189961391, ["#130040", "#262E6D", "#324E99", "#6472B9", "#7E8BC8"]),
    ("Enrapturess Dusk", "Purple", 99189961396, ["#1E1435", "#413549", "#534D5E", "#6E6773", "#817A86"]),
    ("Hive Fleet Purple", "Purple", 99189961401, ["#1E1A40", "#3C1E54", "#655192", "#8769B1", "#8F82AE"]),
    ("Magnus the Red", "Purple", 99189961406, ["#3A202D", "#4A123E", "#76003F", "#9A1B59", "#AA4277"]),
    ("Eye of Terror", "Pink", 99189961411, ["#920030", "#BD0047", "#C20060", "#D4417B", "#DB6499"]),
    ("Carthalos Skin", "Flesh", 99189961241, ["#241815", "#2D140C", "#4E2212", "#5F3A37", "#795346"]),
    ("Celestine Skin", "Flesh", 99189961251, ["#CD8169", "#D58B70", "#D99578", "#EAA889", "#DDB398"]),
    ("Gnarlwood", "Brown", 99189961216, ["#342928", "#514235", "#725C44", "#776857", "#887B67"]),
    ("Necrolith Bone", "Bone", 99189961231, ["#877561", "#B0916A", "#B99F7D", "#C1AB86", "#BCB79E"]),
    ("Dataslate Grey", "Grey", 99189961256, ["#2B2D28", "#3E3D35", "#555650", "#737069", "#878983"]),
    ("Blackstone Void", "Black", 99189961266, ["#000208", "#4E5458", "#6E7074", "#9B9D9F", "#FFFFFF"]),
]


def slugify(text: str) -> str:
    text = text.lower().replace("\u2019", "").replace("'", "")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


def shop_url(name: str) -> str:
    """warhammer.com product URL: apostrophes dropped, spaces to hyphens, case kept."""
    slug = re.sub(r"\s+", "-", name.replace("'", "").replace("\u2019", ""))
    return f"{SHOP_URL}Tone-Pro-{slug}"


def build_paints() -> list[dict]:
    paints = []
    for family, colour_range, first_sku, tones in TONE_PRO_FAMILIES:
        assert len(tones) == 5, family
        for tone, hex_value in enumerate(tones, start=1):
            name = f"{family} {tone}"
            paints.append({
                "brand": "Games Workshop",
                "brandData": {},
                "category": "Tone Pro",
                "colourRange": colour_range,
                "currency": "GBP",
                "discontinued": False,
                "hex": hex_value,
                "id": f"citadel-tone-pro-{slugify(name)}",
                "impcat": {"layerId": None, "shadeId": None},
                "name": name,
                "price": PRICE_GBP,
                "range": "Citadel Tone Pro",
                "sku": str(first_sku + tone - 1),
                "type": "opaque",
                "url": shop_url(name),
            })
    return sorted(paints, key=lambda p: p["name"])


def tone_pro_hits_from_har(har_path: str) -> dict[str, dict]:
    """Return {paint name: {"sku", "url"}} for every Tone Pro pot in a HAR.

    Reads the Algolia search responses warhammer.com makes, as the Citadel
    scraper does: JSON bodies with "results"[].hits[] (or a top-level "hits").
    """
    with open(har_path, "r", encoding="utf-8") as f:
        har = json.load(f)

    found = {}
    for entry in har["log"]["entries"]:
        text = entry.get("response", {}).get("content", {}).get("text")
        if not text:
            continue
        try:
            body = json.loads(text)
        except json.JSONDecodeError:
            continue
        if not isinstance(body, dict):
            continue
        hit_lists = [r.get("hits", []) for r in body.get("results", []) if isinstance(r, dict)]
        hit_lists.append(body.get("hits", []))
        for hits in hit_lists:
            for hit in hits:
                name = (hit.get("name") or "").strip()
                if not name.startswith(NAME_PREFIX):
                    continue
                sku = re.search(r"\d{11}", str(hit.get("sku") or ""))
                slug = hit.get("slug") or ""
                found[name[len(NAME_PREFIX):]] = {
                    "sku": sku.group(0) if sku else "",
                    "url": f"{SHOP_URL}{slug}" if slug else "",
                }
    return found


def check_har(har_path: str) -> bool:
    """Compare the generated paints with a HAR. Return True if they agree."""
    shop = tone_pro_hits_from_har(har_path)
    if not shop:
        print(f"No Tone Pro products found in {har_path}.")
        return False

    paints = {p["name"]: p for p in build_paints()}
    problems = []
    for name, live in sorted(shop.items()):
        paint = paints.get(name)
        if paint is None:
            problems.append(f"  not in table: {name} (sku {live['sku'] or '?'})")
            continue
        for field in ("sku", "url"):
            if live[field] and live[field] != paint[field]:
                problems.append(f"  {name}: {field} is {paint[field]}, shop has {live[field]}")
    for name in sorted(paints.keys() - shop.keys()):
        problems.append(f"  not in HAR: {name}")

    print(f"{len(shop)} Tone Pro products in HAR, {len(paints)} in table.")
    if problems:
        print("Differences:")
        print("\n".join(problems))
        return False
    print("Table matches the shop.")
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--output-dir", default=str(Path(__file__).parent))
    parser.add_argument(
        "--check-har",
        metavar="HAR",
        help="Cross-check SKUs and URLs against a warhammer.com HAR instead of writing JSON.",
    )
    args = parser.parse_args()

    if args.check_har:
        sys.exit(0 if check_har(args.check_har) else 1)

    paints = build_paints()
    out = Path(args.output_dir) / "citadel-tone-pro.json"
    out.write_text(json.dumps(paints, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wrote {len(paints)} paints to {out}")


if __name__ == "__main__":
    main()
