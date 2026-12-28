# Data dictionary

Made by `10_governance` from Unity Catalog.

## bronze_countries

Raw rows, exactly as they came in the file. Never changed by hand

| Column | Type | Meaning |
|---|---|---|
| `country_code` | STRING | Raw country number |
| `country_name` | STRING | Raw country name |
| `country_iso2` | STRING | Raw country code, 2 letters |
| `country_iso3` | STRING | Raw country code, 3 letters |
| `_rescued_data` | STRING | Anything in the row that did not fit the known columns |
| `_file` | STRING | File that the row was read from |
| `_release` | STRING | BACI release of that file |
| `_batch_id` | STRING | Pipeline run that loaded the row |
| `_loaded_at` | TIMESTAMP | Time when the row was loaded |

## bronze_products

Raw rows, exactly as they came in the file. Never changed by hand

| Column | Type | Meaning |
|---|---|---|
| `code` | STRING | Raw product code |
| `description` | STRING | What the product code means |
| `_rescued_data` | STRING | Anything in the row that did not fit the known columns |
| `_file` | STRING | File that the row was read from |
| `_release` | STRING | BACI release of that file |
| `_batch_id` | STRING | Pipeline run that loaded the row |
| `_loaded_at` | TIMESTAMP | Time when the row was loaded |

## bronze_trade

Raw rows, exactly as they came in the file. Never changed by hand

| Column | Type | Meaning |
|---|---|---|
| `t` | STRING | Raw year |
| `i` | STRING | Raw seller number |
| `j` | STRING | Raw buyer number |
| `k` | STRING | Raw product code |
| `v` | STRING | Raw value, thousand US dollars |
| `q` | STRING | Raw weight, metric tons |
| `_rescued_data` | STRING | Anything in the row that did not fit the known columns |
| `_file` | STRING | File that the row was read from |
| `_release` | STRING | BACI release of that file |
| `_batch_id` | STRING | Pipeline run that loaded the row |
| `_loaded_at` | TIMESTAMP | Time when the row was loaded |

## gold_backtest

One row per product and year: score the year before, what the top seller did, and what happened to the price of the others

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `top_seller` | INT | Biggest seller, BACI country number |
| `growth_needed` | DOUBLE | Score from the year before. 1.0 = all other sellers together must double |
| `world_kusd` | DOUBLE | World trade of this product in the year before, thousand US dollars |
| `top_before` | DOUBLE | Tons sold by the top seller in the year before |
| `top_after` | DOUBLE | Tons sold by the top seller in this year |
| `price_before` | DOUBLE | Price of all other sellers in the year before, thousand US dollars per ton |
| `price_after` | DOUBLE | Price of all other sellers in this year, thousand US dollars per ton |
| `top_change` | DOUBLE | Change in tons sold by the top seller. -0.3 = 30% less |
| `log_move` | DOUBLE | Natural log of price_after / price_before |
| `extra_price_rise` | DOUBLE | Price rise above the middle rise of all products in that year |
| `shock` | BOOLEAN | True when the top seller sold at least 30% fewer tons than the year before |

## gold_buyer_risk

One row per year, buyer and product, with its biggest seller. concentration: 1.0 = one seller only

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `importer` | INT | Country that buys, BACI number. Name is in silver_countries |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `bought_kusd` | DOUBLE | Everything this country bought of this product, thousand US dollars |
| `sellers` | LONG | Number of countries it bought from |
| `top_seller` | INT | Biggest seller, BACI country number |
| `top_kusd` | DOUBLE | Bought from the biggest seller, thousand US dollars |
| `concentration` | DOUBLE | Sum of squared seller shares. 1.0 = one seller only |
| `top_share` | DOUBLE | Part bought from the biggest seller by value, 0 to 1 |
| `seller_world_share` | DOUBLE | Part of world trade by value that the biggest seller has, 0 to 1 |
| `growth_needed` | DOUBLE | How much all others must grow to replace the biggest seller. 1.0 = they must double |

## gold_price

World price per ton by product and year, using only trades where the weight is known

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `usd_per_ton` | DOUBLE | World price, US dollars per ton, from trades with a known weight |
| `tons` | DOUBLE | Tons in all trades with a known weight |
| `value_kusd` | DOUBLE | Value of all trades with a known weight, thousand US dollars |

## gold_shock_cases_2018_2023

One row per year, product, buyer and big seller: how much the buyer depended on the seller, and what happened next

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `exporter` | INT | Country that sells, BACI number. Name is in silver_countries |
| `importer` | INT | Country that buys, BACI number. Name is in silver_countries |
| `pair_before` | DOUBLE | Tons this buyer got from this seller in the year before |
| `buyer_before` | DOUBLE | Tons this buyer got from everyone in the year before |
| `seller_before` | DOUBLE | Tons this seller sold to everyone in the year before |
| `buyer_kusd` | DOUBLE | Everything this buyer bought in the year before, thousand US dollars |
| `seller_world_share` | DOUBLE | Part of world trade by value that this seller had in the year before, 0 to 1 |
| `pair_after` | DOUBLE | Tons this buyer got from this seller in this year |
| `seller_after` | DOUBLE | Tons this seller sold to everyone in this year |
| `buyer_after` | DOUBLE | Tons this buyer got from everyone in this year |
| `dependence` | DOUBLE | Part of the buyer's tons that came from this seller in the year before, 0 to 1 |
| `seller_change_elsewhere` | DOUBLE | Change in tons this seller sold to all other buyers |
| `shock` | BOOLEAN | True when the seller sold at least 30% fewer tons to all other buyers |
| `ran_short` | BOOLEAN | True when the buyer's total tons fell by 30% or more |

## gold_shock_cases_2024_2024

One row per year, product, buyer and big seller: how much the buyer depended on the seller, and what happened next

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `exporter` | INT | Country that sells, BACI number. Name is in silver_countries |
| `importer` | INT | Country that buys, BACI number. Name is in silver_countries |
| `pair_before` | DOUBLE | Tons this buyer got from this seller in the year before |
| `buyer_before` | DOUBLE | Tons this buyer got from everyone in the year before |
| `seller_before` | DOUBLE | Tons this seller sold to everyone in the year before |
| `buyer_kusd` | DOUBLE | Everything this buyer bought in the year before, thousand US dollars |
| `seller_world_share` | DOUBLE | Part of world trade by value that this seller had in the year before, 0 to 1 |
| `pair_after` | DOUBLE | Tons this buyer got from this seller in this year |
| `seller_after` | DOUBLE | Tons this seller sold to everyone in this year |
| `buyer_after` | DOUBLE | Tons this buyer got from everyone in this year |
| `dependence` | DOUBLE | Part of the buyer's tons that came from this seller in the year before, 0 to 1 |
| `seller_change_elsewhere` | DOUBLE | Change in tons this seller sold to all other buyers |
| `shock` | BOOLEAN | True when the seller sold at least 30% fewer tons to all other buyers |
| `ran_short` | BOOLEAN | True when the buyer's total tons fell by 30% or more |

## gold_supplier_power

One row per year, product and seller. growth_needed = how much all other sellers together must grow to replace this one (1.0 = they must double)

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `exporter` | INT | Country that sells, BACI number. Name is in silver_countries |
| `value_kusd` | DOUBLE | Value in thousand US dollars |
| `tons` | DOUBLE | Weight in metric tons. Empty when it is not known |
| `world_kusd` | DOUBLE | World trade of this product in this year, thousand US dollars |
| `seller_rank` | INT | 1 = biggest seller of this product in this year, by value |
| `world_share` | DOUBLE | Part of world trade by value that this seller has, 0 to 1 |
| `growth_needed` | DOUBLE | How much all other sellers together must grow to replace this seller. 1.0 = they must double |

## pipeline_log

One row for each pipeline step that ran

| Column | Type | Meaning |
|---|---|---|
| `step` | STRING | Pipeline step |
| `source` | STRING | Data source or table of that step |
| `batch_id` | STRING | Pipeline run or release |
| `rows` | LONG | Rows written or changed |
| `seconds` | DOUBLE | Run time in seconds |
| `note` | STRING | Details of the run |
| `finished_at` | TIMESTAMP | Time when the step ended |

## quarantine_countries

Rows that could not be used, with the reason. Nothing is thrown away silently

| Column | Type | Meaning |
|---|---|---|
| `country` | INT | BACI country number |
| `name` | STRING | Country name in English |
| `iso3` | STRING | Country code with 3 characters, for example IND |
| `_release` | STRING | BACI release of that file |
| `_file` | STRING | File that the row was read from |
| `_problems` | ARRAY | Why the row was put aside |

## quarantine_products

Rows that could not be used, with the reason. Nothing is thrown away silently

| Column | Type | Meaning |
|---|---|---|
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `description` | STRING | What the product code means |
| `_release` | STRING | BACI release of that file |
| `_file` | STRING | File that the row was read from |
| `_problems` | ARRAY | Why the row was put aside |

## quarantine_trade

Rows that could not be used, with the reason. Nothing is thrown away silently

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `exporter` | INT | Country that sells, BACI number. Name is in silver_countries |
| `importer` | INT | Country that buys, BACI number. Name is in silver_countries |
| `value_kusd` | DOUBLE | Value in thousand US dollars |
| `tons` | DOUBLE | Weight in metric tons. Empty when it is not known |
| `_release` | STRING | BACI release of that file |
| `_file` | STRING | File that the row was read from |
| `_problems` | ARRAY | Why the row was put aside |

## silver_countries

Country codes and names used in BACI

| Column | Type | Meaning |
|---|---|---|
| `country` | INT | BACI country number |
| `name` | STRING | Country name in English |
| `iso3` | STRING | Country code with 3 characters, for example IND |
| `release` | STRING | BACI release that this row comes from, for example 202601 |

## silver_products

Product codes (HS 2017, 6 digits) and what they mean

| Column | Type | Meaning |
|---|---|---|
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `description` | STRING | What the product code means |
| `release` | STRING | BACI release that this row comes from, for example 202601 |

## silver_trade

World trade by year, product, seller and buyer. One row per flow, newest release. Source: CEPII BACI

| Column | Type | Meaning |
|---|---|---|
| `year` | INT | Calendar year of the trade |
| `product` | STRING | Product code, HS 2017, 6 digits. Text, because codes can start with 0 |
| `exporter` | INT | Country that sells, BACI number. Name is in silver_countries |
| `importer` | INT | Country that buys, BACI number. Name is in silver_countries |
| `value_kusd` | DOUBLE | Value in thousand US dollars |
| `tons` | DOUBLE | Weight in metric tons. Empty when it is not known |
| `release` | STRING | BACI release that this row comes from, for example 202601 |
