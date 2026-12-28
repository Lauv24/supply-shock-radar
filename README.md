# Supply Shock Radar

**If one country stops selling a product, who runs short, and who else can sell it?**

A data pipeline on Databricks (PySpark, SQL, Delta Lake) that answers this with real world trade data: about 200 countries and 5,000 products.

Example, 2024 data: if China stops selling penicillin ingredients (HS 294110), India is hit hardest. 96% of its imports came from China. The radar names Austria, Spain and the United Kingdom as the first sellers to ask.

## How it works

| Step | Notebook | What it does |
|---|---|---|
| Fetch | `01_fetch` | Downloads one release of the data and unpacks it, one file per year |
| Bronze | `02_bronze` | Auto Loader reads only new files and keeps every row as it came, with its file and release |
| Silver | `03_silver` | Sets types, puts broken rows aside with the reason, then syncs year by year with `MERGE`: update, add, remove |
| Gold | `04_gold` | Seller power, buyer risk and price tables |
| Checks | `05_checks` | Seven checks. The job stops if the numbers do not add up |
| Governance | `10_governance` | Writes the meaning of every table and column, sets labels and access. The job stops if a rule is broken |
| Tests | `06_backtest`, `07_who_runs_short` | Do the scores really work? |
| Radar | `08_radar` | Pick a country and a product, see who is hit and who can help |

`make_job.py` joins the first six steps into one Databricks job. The sources are described in one place (`notebooks/common.py`), so a new source is a new entry there.

## Data governance

Kept in Unity Catalog, and checked on every run by `10_governance`:

* **Meaning:** all 16 tables and 138 columns have a written description. [DATA_DICTIONARY.md](DATA_DICTIONARY.md) is made from the catalog itself.
* **Labels:** each table is tagged with its layer, data source, licence and whether it holds personal data (none does).
* **Access:** nobody but the owner can write. Readers can be given the gold tables only: `python go.py 10_governance readers=<group>`.
* **Lineage:** Unity Catalog records which table feeds which, from bronze to gold.

Tested by breaking it: an extra table with no description, open to all users, made the step fail and name the table, the column and the access.

**New columns.** `python test_new_column.py` loads a file, then one with an extra column. The load stops once, the job starts it again, the column is added, and no row is lost or loaded twice.

## Does it work?

The rules were written on 2018-2023. The year 2024 was loaded only afterwards and tested once. The 2018-2023 numbers come from the January 2025 release.

**Who runs short.** A shock means: a seller with at least 10% of the world market sells at least 30% fewer tons to everyone *except* the buyer being tested. Running short means: the buyer's total tons fall by at least 30%.

| Share bought from that seller | Ran short after a shock, 2018-2023 | Normal years | Ran short after a shock, 2024 | No shock, 2024 |
|---|---|---|---|---|
| under 25% | 29.6% | 18.0% | 25.7% | 17.5% |
| 25-50% | 31.2% | 14.7% | 27.6% | 13.9% |
| 50-75% | 37.2% | 16.9% | 35.7% | 15.2% |
| 75% or more | 49.5% | 23.8% | **48.0%** | **20.9%** |

**Who fills the gap.** The seller that really filled the gap was in the radar's list of five in 55.4% of cases (2018-2023) and **59.3%** (2024). Naming the five biggest sellers in the world instead finds 40.5% and 44.8%.

**What does not work**

* The first score could not tell which prices would jump after a shock (AUC 0.534, where 0.5 is a coin toss). It is still in `06_backtest`.
* As one ranking over all buyers, the share is weak too (AUC 0.535 in 2024; simply guessing "small buyers run short" gives 0.544). It is useful at the top end, for buyers who get most of their supply from one seller.

**Correction release.** Loading the January 2026 release over the January 2025 one added 11,776,898 rows, removed 123,230 and updated 35,789,846. Silver then had 89,207,221 rows, exactly the same as the new files.

**Speed.** Turning text into numbers for one year of data took 1.1 s with built-in Spark functions and 8.5 s with a Python function, about 7.7 times slower.

## Run it

1. Make a free Databricks account and install the SDK: `pip install databricks-sdk`
2. Set `DATABRICKS_HOST` to your workspace address.
3. `python make_job.py run 202501`, then `python make_job.py run 202601` to see a correction release arrive.
4. `python go.py 08_radar seller=CHN product=294110`

## Data and limits

* Data: BACI by CEPII, licence Etalab 2.0. Gaulier, G. and Zignago, S. (2010), *BACI: International Trade Database at the Product-Level*. CEPII Working Paper 2010-23.
* The data is yearly, so the radar cannot see a shock that starts and ends inside one year.
* It does not know what each country makes for itself, how much stock it has, or how much a seller could really add.
* The radar counts tons. For small, costly goods such as computer chips, the weights look unreliable (for example, Uruguay shows up as a chip seller for Thailand), so treat those answers with care.
* The data has no line for Taiwan. It is inside "Other Asia, nes"; the radar accepts `TWN` for it.
* Built with the help of AI coding tools.
