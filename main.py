from pyspark.sql import SparkSession
from pyspark.sql.functions import trim, col, lower, to_timestamp, lit, regexp_replace
from pyspark.sql.types import DoubleType, IntegerType

spark=SparkSession.builder.appName("").getOrCreate()

ci=spark.read.csv("covid_CIV.csv",header=True)

for i in ci.columns:
    ci=ci.withColumn(i,lower(trim(col(i))))


ci=ci.withColumn("iso_code",lit("civ"))
ci=ci.withColumn("continent",lit("africa"))
ci=ci.withColumn("location",lit("cote d'ivoire"))

double_cols = [
    "total_cases",
    "new_cases",
    "new_cases_smoothed",
    "total_deaths",
    "new_deaths",
    "new_deaths_smoothed",
    "total_cases_per_million",
    "new_cases_per_million",
    "new_cases_smoothed_per_million",
    "total_deaths_per_million",
    "new_deaths_per_million",
    "new_deaths_smoothed_per_million",
    "reproduction_rate",
    "icu_patients",
    "icu_patients_per_million",
    "hosp_patients",
    "hosp_patients_per_million",
    "weekly_icu_admissions",
    "weekly_icu_admissions_per_million",
    "weekly_hosp_admissions",
    "weekly_hosp_admissions_per_million",
    "total_tests",
    "new_tests",
    "total_tests_per_thousand",
    "new_tests_per_thousand",
    "new_tests_smoothed",
    "new_tests_smoothed_per_thousand",
    "positive_rate",
    "tests_per_case",
    "total_vaccinations",
    "people_vaccinated",
    "people_fully_vaccinated",
    "total_boosters",
    "new_vaccinations",
    "new_vaccinations_smoothed",
    "total_vaccinations_per_hundred",
    "people_vaccinated_per_hundred",
    "people_fully_vaccinated_per_hundred",
    "total_boosters_per_hundred",
    "new_vaccinations_smoothed_per_million",
    "new_people_vaccinated_smoothed",
    "new_people_vaccinated_smoothed_per_hundred",
    "stringency_index",
    "population_density",
    "median_age",
    "aged_65_older",
    "aged_70_older",
    "gdp_per_capita",
    "extreme_poverty",
    "cardiovasc_death_rate",
    "diabetes_prevalence",
    "female_smokers",
    "male_smokers",
    "handwashing_facilities",
    "hospital_beds_per_thousand",
    "life_expectancy",
    "human_development_index",
    "excess_mortality_cumulative_absolute",
    "excess_mortality_cumulative",
    "excess_mortality",
    "excess_mortality_cumulative_per_million"
]

for i in double_cols:
    ci=ci.withColumn(i,col(i).cast(DoubleType()))

ci=ci.withColumn("population",col("population").cast(IntegerType()))
ci=ci.dropDuplicates()
ci=ci.withColumn("date",to_timestamp(col("date"),"yyyy-MM-dd"))
ci=ci.withColumn("tests_units",regexp_replace(col("tests_units"),r"[^a-zA-Z0-9]",""))
ci.show(50,False)
ci.write.csv("C:/Users/traore/Desktop/travaux termines/covid_CIV",mode="overwrite",header=True)