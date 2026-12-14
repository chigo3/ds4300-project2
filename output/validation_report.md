# Validation report

Generated 2026-12-14T01:30:05+00:00 for bronze load `2026-12-14`.

## 1. Row counts: source -> raw -> clean

| dataset | source | raw (S3) | clean table | clean rows | difference explained |
|---|---|---|---|---|---|
| wdi_data | 398468 | 398468 | silver.wdi_values | 9053064 | unpivoted: 398468 rows x 66 year columns = 26298888 cells, 9053064 non-empty kept |
| wdi_data |  |  | silver.wdi_indicators | 1498 | one row per distinct indicator code |
| wdi_country | 265 | 265 | silver.wdi_countries | 265 | 1:1 |
| owid_co2 | 56269 | 56269 | silver.owid_co2 | 56269 | 1:1 |
| restcountries | 254 | 254 | silver.countries | 254 | 1:1 (one row per document) |
| restcountries |  |  | silver.country_borders | 654 | exploded child table |
| restcountries |  |  | silver.country_languages | 424 | exploded child table |
| restcountries |  |  | silver.country_currencies | 271 | exploded child table |
| restcountries |  |  | silver.country_timezones | 341 | exploded child table |
| restcountries |  |  | silver.country_continents | 256 | exploded child table |
| restcountries |  |  | silver.country_capitals | 254 | exploded child table |
| restcountries |  |  | silver.country_gini | 735 | exploded child table |

Duplicates (silver):

| table | rows in | exact duplicates removed | rows flagged (duplicate key) | key |
|---|---|---|---|---|
| wdi_values | 9053064 | 0 | 0 | country_code, indicator_code, year |
| wdi_indicators | 1498 | 0 | 0 | indicator_code |
| wdi_countries | 265 | 0 | 0 | country_code |
| owid_co2 | 56269 | 0 | 0 | country, year |
| countries | 254 | 0 | 0 | iso3 |
| country_borders | 656 | 2 | 0 | iso3, border_iso3 |
| country_languages | 425 | 1 | 0 | iso3, iso639_3 |
| country_currencies | 272 | 1 | 0 | iso3, currency_code |
| country_timezones | 344 | 3 | 0 | iso3, utc_offset |
| country_continents | 257 | 1 | 0 | iso3, continent |
| country_capitals | 254 | 0 | 0 | iso3, capital_name |
| country_gini | 735 | 0 | 0 | iso3, year |

## 2. Row counts: curated (gold)

| curated table | built from | rows | expected rows and why |
|---|---|---|---|
| gold.country_year_metrics | countries + wdi_countries + wdi_values + owid_co2 | 5150 | 206 shared countries x 25 years (2000-2024) = 5150 |
| gold.country_decoupling | country_year_metrics | 206 | one per shared country = 206 |
| gold.country_profile | country_year_metrics + country_borders | 206 | one per shared country = 206 |
| gold.landlocked_neighbor_pairs | country_borders + country_profile | 117 | border pairs where one side is one of the 43 landlocked shared countries and the other a coastal shared country = 117 |

## 3. Join-key checks on curated tables

| table | key | null keys | rows | distinct keys | result |
|---|---|---|---|---|---|
| gold.country_year_metrics | iso3, year | 0 | 5150 | 5150 | PASS |
| gold.country_decoupling | iso3 | 0 | 206 | 206 | PASS |
| gold.country_profile | iso3 | 0 | 206 | 206 | PASS |
| gold.landlocked_neighbor_pairs | landlocked_iso3, neighbor_iso3 | 0 | 117 | 117 | PASS |

## 4. Record traces (CAN, NPL, STP; GDP per capita and CO2 per capita in 2020)

### CAN

| stage | where | what we see |
|---|---|---|
| source | DocumentDB restcountries.countries | names.common=Canada, landlocked=False, region=Americas |
| source | RDS wdi_data (wide) | NY.GDP.PCAP.KD "2020" = 42366.17109352646 (Canada) |
| source | RDS owid_co2 | co2_per_capita = 13.715 (Canada) |
| raw | raw/restcountries/2026-12-14/countries.jsonl | {'common': 'Canada', 'landlocked': False} |
| raw | raw/wdi_data/2026-12-14/*.parquet | "2020" = 42366.17109352646 |
| raw | raw/owid_co2/2026-12-14/*.parquet | co2_per_capita = 13.715 |
| clean | silver.countries | {'common_name': 'Canada', 'name_key': 'CANADA', 'landlocked': False, 'region': 'Americas'} |
| clean | silver.wdi_values | year=2020, value=42366.17109352646 |
| clean | silver.owid_co2 | {'country': 'Canada', 'name_key': 'CANADA', 'co2_per_capita': 13.715} |
| curated | gold.country_year_metrics | {'country_name': 'Canada', 'region': 'Americas', 'landlocked': False, 'gdp_per_capita_usd': 42366.17109352646, 'co2_per_capita_t': 13.715} |
| curated | gold.country_decoupling | {'decoupling_status': 'absolute decoupling', 'gdp_pc_change_pct': 18.9, 'co2_pc_change_pct': -26.1} |

### NPL

| stage | where | what we see |
|---|---|---|
| source | DocumentDB restcountries.countries | names.common=Nepal, landlocked=True, region=Asia |
| source | RDS wdi_data (wide) | NY.GDP.PCAP.KD "2020" = 1031.5361878393398 (Nepal) |
| source | RDS owid_co2 | co2_per_capita = 0.552 (Nepal) |
| raw | raw/restcountries/2026-12-14/countries.jsonl | {'common': 'Nepal', 'landlocked': True} |
| raw | raw/wdi_data/2026-12-14/*.parquet | "2020" = 1031.5361878393398 |
| raw | raw/owid_co2/2026-12-14/*.parquet | co2_per_capita = 0.552 |
| clean | silver.countries | {'common_name': 'Nepal', 'name_key': 'NEPAL', 'landlocked': True, 'region': 'Asia'} |
| clean | silver.wdi_values | year=2020, value=1031.5361878393398 |
| clean | silver.owid_co2 | {'country': 'Nepal', 'name_key': 'NEPAL', 'co2_per_capita': 0.552} |
| curated | gold.country_year_metrics | {'country_name': 'Nepal', 'region': 'Asia', 'landlocked': True, 'gdp_per_capita_usd': 1031.5361878393398, 'co2_per_capita_t': 0.552} |
| curated | gold.country_decoupling | {'decoupling_status': 'coupled growth', 'gdp_pc_change_pct': 115.6, 'co2_pc_change_pct': 333.3} |

### STP

| stage | where | what we see |
|---|---|---|
| source | DocumentDB restcountries.countries | names.common=São Tomé and Príncipe, landlocked=False, region=Africa |
| source | RDS wdi_data (wide) | NY.GDP.PCAP.KD "2020" = 1430.8411929909644 (Sao Tome and Principe) |
| source | RDS owid_co2 | co2_per_capita = 0.657 (Sao Tome and Principe) |
| raw | raw/restcountries/2026-12-14/countries.jsonl | {'common': 'São Tomé and Príncipe', 'landlocked': False} |
| raw | raw/wdi_data/2026-12-14/*.parquet | "2020" = 1430.8411929909644 |
| raw | raw/owid_co2/2026-12-14/*.parquet | co2_per_capita = 0.657 |
| clean | silver.countries | {'common_name': 'São Tomé and Príncipe', 'name_key': 'SAOTOMEANDPRINCIPE', 'landlocked': False, 'region': 'Africa'} |
| clean | silver.wdi_values | year=2020, value=1430.8411929909644 |
| clean | silver.owid_co2 | {'country': 'Sao Tome and Principe', 'name_key': 'SAOTOMEANDPRINCIPE', 'co2_per_capita': 0.657} |
| curated | gold.country_year_metrics | {'country_name': 'São Tomé and Príncipe', 'region': 'Africa', 'landlocked': False, 'gdp_per_capita_usd': 1430.8411929909644, 'co2_per_capita_t': 0.657} |
| curated | gold.country_decoupling | {'decoupling_status': 'coupled growth', 'gdp_pc_change_pct': 43.1, 'co2_pc_change_pct': 81.5} |

