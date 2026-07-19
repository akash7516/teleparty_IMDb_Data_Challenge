"""
generate_sample_data.py
------------------------
Creates a small, schema-accurate synthetic sample of the five real IMDb
non-commercial dataset files used by this project:

    title.basics.tsv.gz
    title.ratings.tsv.gz
    title.akas.tsv.gz
    title.principals.tsv.gz
    name.basics.tsv.gz

This is a DEVELOPMENT CONVENIENCE ONLY, so the pipeline can be exercised
end-to-end without first downloading the real multi-GB dataset. For the
actual assignment deliverable, use the real files -- etl_job.py reads the
exact same file names and format either way, so nothing else needs to
change once you point --input at the real data.

Usage:
    python scripts/generate_sample_data.py --out data/sample --titles 4000 --people 800
"""
import argparse
import csv
import gzip
import random
from pathlib import Path

GENRES = ["Drama", "Comedy", "Action", "Thriller", "Documentary", "Romance",
          "Horror", "Sci-Fi", "Animation", "Crime"]
TITLE_TYPES = ["movie", "short", "tvMovie", "video", "tvSeries"]
PROFESSIONS = ["actor", "actress", "director", "writer", "producer",
               "composer", "cinematographer", "editor", "self"]
CREDIT_CATEGORIES = ["actor", "actress", "director", "writer", "producer",
                     "composer", "cinematographer", "editor", "self",
                     "archive_footage"]
REGIONS = ["US", "GB", "FR", "DE", "IN", "JP", "BR", "ES", "IT", "XWW"]
LANGUAGES = {"US": "en", "GB": "en", "FR": "fr", "DE": "de", "IN": "hi",
             "JP": "ja", "BR": "pt", "ES": "es", "IT": "it", "XWW": None}
AKA_TYPES = ["imdbDisplay", "original", "alternative", "dvd", "festival", "tv", "working"]


def write_tsv_gz(path, header, rows):
    with gzip.open(path, "wt", newline="") as f:
        writer = csv.writer(f, delimiter="\t", lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/sample")
    parser.add_argument("--titles", type=int, default=4000)
    parser.add_argument("--people", type=int, default=800)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    random.seed(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    # --- name.basics: a pool of people, generated first so titles/credits
    #     can reference them ---
    name_rows = []
    nconsts = []
    for i in range(1, args.people + 1):
        nconst = f"nm{i:07d}"
        nconsts.append(nconst)
        professions = random.sample(PROFESSIONS, k=random.randint(1, 3))
        birth = random.randint(1930, 2000)
        death = birth + random.randint(40, 90) if random.random() < 0.2 else "\\N"
        # knownForTitles gets filled in after titles exist; placeholder for now
        name_rows.append({
            "nconst": nconst,
            "primaryName": f"Person {i}",
            "birthYear": birth,
            "deathYear": death,
            "primaryProfession": ",".join(professions),
        })

    # --- title.basics + title.ratings ---
    basics_rows, ratings_rows, akas_rows, principals_rows = [], [], [], []
    known_for = {nc: [] for nc in nconsts}

    for i in range(1, args.titles + 1):
        tconst = f"tt{i:07d}"
        title_type = random.choice(TITLE_TYPES)
        year = random.randint(1920, 2025)
        runtime = random.choice(["\\N", str(random.randint(20, 180))])
        genres = ",".join(random.sample(GENRES, k=random.randint(1, 3)))
        primary_title = f"Title {i}"
        end_year = year + random.randint(0, 6) if title_type == "tvSeries" else "\\N"
        basics_rows.append([
            tconst, title_type, primary_title, primary_title,
            random.choice(["0", "0", "0", "1"]), year, end_year, runtime, genres,
        ])

        if random.random() < 0.85:
            votes = random.randint(5, 900000)
            rating = round(random.uniform(1.0, 9.9), 1)
            ratings_rows.append([tconst, rating, votes])

        # --- credits: a handful of principals per title ---
        cast_size = random.randint(2, 6)
        credited = random.sample(nconsts, k=min(cast_size, len(nconsts)))
        for ordering, nconst in enumerate(credited, start=1):
            category = random.choice(CREDIT_CATEGORIES)
            if category in ("actor", "actress"):
                characters = f'["Character {ordering}"]'
                job = "\\N"
            elif category in ("director", "writer", "producer"):
                characters = "\\N"
                job = "\\N" if random.random() < 0.7 else f"{category} of photography"
            else:
                characters = "\\N"
                job = "\\N"
            principals_rows.append([tconst, ordering, nconst, category, job, characters])
            if len(known_for[nconst]) < 4:
                known_for[nconst].append(tconst)

        # --- alternate titles (akas) for a subset of titles ---
        if random.random() < 0.6:
            n_akas = random.randint(1, 4)
            chosen_regions = random.sample(REGIONS, k=min(n_akas, len(REGIONS)))
            for ordering, region in enumerate(chosen_regions, start=1):
                language = LANGUAGES[region] or "\\N"
                aka_type = random.choice(AKA_TYPES)
                is_original = "1" if ordering == 1 else "0"
                akas_rows.append([
                    tconst, ordering, f"{primary_title} ({region})", region,
                    language, aka_type, "\\N", is_original,
                ])

    # backfill knownForTitles now that titles exist
    for row in name_rows:
        row["knownForTitles"] = ",".join(known_for[row["nconst"]]) or "\\N"

    write_tsv_gz(out / "title.basics.tsv.gz",
                 ["tconst", "titleType", "primaryTitle", "originalTitle", "isAdult",
                  "startYear", "endYear", "runtimeMinutes", "genres"], basics_rows)
    write_tsv_gz(out / "title.ratings.tsv.gz",
                 ["tconst", "averageRating", "numVotes"], ratings_rows)
    write_tsv_gz(out / "title.akas.tsv.gz",
                 ["titleId", "ordering", "title", "region", "language", "types",
                  "attributes", "isOriginalTitle"], akas_rows)
    write_tsv_gz(out / "title.principals.tsv.gz",
                 ["tconst", "ordering", "nconst", "category", "job", "characters"],
                 principals_rows)
    write_tsv_gz(out / "name.basics.tsv.gz",
                 ["nconst", "primaryName", "birthYear", "deathYear",
                  "primaryProfession", "knownForTitles"],
                 [[r["nconst"], r["primaryName"], r["birthYear"], r["deathYear"],
                   r["primaryProfession"], r["knownForTitles"]] for r in name_rows])

    print(f"Generated {len(basics_rows):,} basics, {len(ratings_rows):,} ratings, "
          f"{len(akas_rows):,} akas, {len(principals_rows):,} principals, "
          f"{len(name_rows):,} names -> {out}/")


if __name__ == "__main__":
    main()
