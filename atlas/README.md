# Where the trail goes cold

How far can you follow aid money through IATI data, and what stops you? This folder takes the traceability graph in the
rest of the repo further: it measures where each payment's trail ends, repairs broken references, predicts missing links,
and serves the result as a site at [iati.rorads.com](https://iati.rorads.com/).

It doesn't need the Postgres and Neo4j set-up in the parent folder. It reads the
[IATI Tables](https://tables.iatistandard.org/) CSV download with DuckDB.

    uv sync
    ./run.sh              # everything; needs ~15 GB of disk, and the `claude` CLI signed in for steps 05 and 09
    uv run python dev.py  # the site and API at http://127.0.0.1:8765/
    uv run python pipeline/15_check.py   # do the numbers written into the site still match the data?

Data goes to `~/data/iati` (or `$IATI_DATA`), outside the repo.

## Pipeline

| Step | What it does |
|---|---|
| `01_stage` | CSV to Parquet, only the tables used |
| `02_refs` | Collects every activity-to-activity reference and works out what it really points at (exact, itself, an organisation, a stale prefix, nothing) |
| `03_orgs` | Gives every payer and receiver one key across codes, aliases and free-text names |
| `04`, `05`, `05b` | Haiku labels 10,600 receiving organisations and matches names to publishers |
| `06_trail` | Builds the edge list, and decides where the trail ends for each disbursement since 2018 |
| `07`, `08` | Features and a LightGBM model that guess the missing hand-offs, tested on organisations it hasn't seen |
| `09_judge` | Haiku reads both records of each guess; scored on known answers first |
| `10_graph` | Longest trails, loops, and which funder each trail starts with |
| `11_exposure` | How much each organisation's income depends on each funder, directly and through others |
| `12_facts` | Every headline number, in one file |
| `13_links` | Combines model and judge into a probability, allowing for payments that have no match to find |
| `14_site` | Writes `site/data/` and the API's SQLite file |
| `16_dots` | Three layouts of every activity that joins up, for the map at the top of the site (`site/dots/`) |
| `17_match` | Worked examples for the animation of how a link is found (`site/match/`) |

`film/figures.py` takes the blog post's pictures and the site's sharing card from the local site. `film/make.py` records the short film used in the blog post, frame by frame, from the same components.

## Choices worth knowing

- **Links count from either end.** A payment is followed if the payer points at the receiver's activity, or the receiver's
  activity points back at the payer's (or at its parent programme).
- **Weaker fields can add links but not overrule.** Provider ids on outgoing payments, planned disbursements, the extending
  role, and parents or children in another organisation are used (`02_refs` lists what is left out and why), unless they
  contradict what the main payment fields say.
- **The model only considers activities that name the funder**, in training and in use. Every declared link does that by
  construction, so letting it be a feature would leak the answer.
- **Test precision isn't real precision.** Known-answer payments always have a right answer; most real ones don't.
  `08` repeats its test with the right answers removed, and `13` uses that to estimate how often guesses are right in use.
- **Redacted receivers stay redacted.** They are counted and never resolved. Free-text receivers that can't be
  recognised as organisations are shown without a name, since some are individuals.
- **Left out of money totals:** US military assistance, ledger journals, World Bank trust-fund records duplicated in the
  Bank's own feed, two publishers with implausible values, and single payments that look like currency slips
  (`slips.parquet` lists them).

## Hosting

Static files on S3 and CloudFront, plus one Lambda for search and tracing that carries its own SQLite file (`infra/`).
Nothing runs when nobody is looking. The Lambda and bucket only answer CloudFront.

**The pages** (`site/`) deploy themselves: a push to `main` that changes them runs `.github/workflows/deploy-atlas.yml`, which
signs in to AWS through GitHub's OIDC, with no stored keys. `infra/deploy.sh` does the same by hand.

**The search and trace API, and the infrastructure,** need an AWS sign-in on Rory's Mac. Do this after rebuilding the data,
because `api/trace.sqlite` isn't in git:

    aws login --profile hub
    infra/build-api.sh && terraform -chdir=infra init && terraform -chdir=infra apply
