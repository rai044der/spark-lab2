import os
import datetime
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, to_date, year, sum as _sum, month, desc, explode
from pyspark.sql.functions import trim, lower, count

def main():
    spark = SparkSession.builder \
        .appName("LAX_Traffic_Analysis") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    input_path = "/opt/spark/work-dir/data/input.json"

    timestamp = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    output_dir_name = f"output_{timestamp}"
    output_dir = f"/opt/spark/work-dir/data/{output_dir_name}"

    os.makedirs(output_dir, exist_ok=True)

    report_file = os.path.join(output_dir, "report.txt")
    data_file = os.path.join(output_dir, "results.json")

    def write_report_line(text):
        with open(report_file, "a", encoding="utf-8") as f:
            f.write(text + "\n")

    write_report_line(f"Дата запуска: {timestamp}")

    # Загрузка "сырого" JSON
    raw_df = spark.read.option("multiLine", False).json(input_path)

    df = raw_df.select(
        col("Name").alias("Name"),
        col("IsNetObject").alias("IsNetObject"),
        col("TypeService").alias("TypeService"),
        col("OperatingCompany").alias("OperatingCompany"),
        col("AdmArea").alias("AdmArea"),
        col("WorkingHours").alias("WorkingHours"),
        # … другие поля, которые вам нужны
    )

    # Описание данных
    write_report_line("\n1. ПРЕОБРАЗОВАННАЯ СХЕМА ДАННЫХ:")
    schema_str = df._jdf.schema().treeString()
    write_report_line(schema_str)

    total_count = df.count()
    write_report_line(f"Всего записей в датасете: {total_count}")

    # Предобработка и типизация
    clean_df = df.withColumn("IsNetObject", col("IsNetObject")) \
        .withColumn("OperatingCompany", col("OperatingCompany")) \
        .withColumn("AdmArea", col("AdmArea"))

    clean_df.cache()

    json_results = {}

    # --- УПРАЖНЕНИЕ 1: Сетевая компания ---
    write_report_line("\n--- УПРАЖНЕНИЕ 1: Сетевая компания ---")

    res1_net_cnt = (
        clean_df
        .filter(col("IsNetObject") == "да")
        .count()
    )

    res1_non_net_cnt = (
        clean_df
        .filter(col("IsNetObject") == "нет")
        .count()
    )

    json_results['res1_net'] = {
        "network":    res1_net_cnt,
        "non_network": res1_non_net_cnt
    }

    write_report_line(f"Сетевых компаний: {res1_net_cnt}, несетевых компаний: {res1_non_net_cnt}")

    # --- УПРАЖНЕНИЕ 2: Топ-10 сетевых компаний ---

    write_report_line("\n--- УПРАЖНЕНИЕ 2: Топ-10 сетевых компаний ---")

    res2_top10_net = clean_df \
        .filter(col("IsNetObject") == "да") \
        .groupBy("Name")                      \
        .agg(count("*").alias("cnt"))       \
        .orderBy(desc("cnt"))               \
        .limit(10)                            \
        .collect()
    

    json_results['res2_top10_net'] = [
        row.asDict() for row in res2_top10_net
    ]

    for row in res2_top10_net:
        write_report_line(f"Компания \"{row['Name']}\", филиалов: {row['cnt']}")

    # --- УПРАЖНЕНИЕ 3: Топ-10 округов по количеству компаний ---

    write_report_line("\n--- УПРАЖНЕНИЕ 3: Топ-10 округов по количеству компаний ---")

    res3_top10_adm = clean_df \
        .groupBy("AdmArea")                      \
        .agg(count("*").alias("cnt"))       \
        .orderBy(desc("cnt"))               \
        .limit(10)                            \
        .collect()
    

    json_results['res3_top10_adm'] = [
        row.asDict() for row in res3_top10_adm
    ]

    for row in res3_top10_adm:
        write_report_line(f"Административный округ: \"{row['AdmArea']}\", компаний: {row['cnt']}")
    
    # --- УПРАЖНЕНИЕ 4: Анализ типов услуг ---

    write_report_line("\n--- УПРАЖНЕНИЕ 4: Анализ типов услуг ---")

    res4_top_services = clean_df \
        .groupBy("TypeService") \
        .agg(count("*").alias("cnt")) \
        .orderBy(desc("cnt")) \
        .limit(5) \
        .collect()

    json_results['res4_top_services'] = [
        row.asDict() for row in res4_top_services
    ]

    for row in res4_top_services:
        write_report_line(f"Тип услуги: \"{row['TypeService']}\", количество: {row['cnt']}")

    # --- УПРАЖНЕНИЕ 5: Анализ времени работы ---
    write_report_line("\n--- УПРАЖНЕНИЕ 5: Анализ времени работы ---")

    df_with_weekend_flag = clean_df.withColumn(
        "works_on_weekend",
        F.exists(
            F.col("WorkingHours"),
            lambda element: F.trim(F.lower(element.getField("DayOfWeek"))).isin("суббота", "воскресенье")
        )
    )

    # 3. Группируем по флагу "works_on_weekend" и считаем количество компаний
    weekend_counts = (
        df_with_weekend_flag
        .groupBy("works_on_weekend")
        .agg(F.count("*").alias("company_count"))
    )

    # 4. Преобразуем результат для удобного сохранения и вывода
    weekend_rows = weekend_counts.collect()

    counts_dict = {}
    for row in weekend_rows:
        key_name = "companies_working_weekends" if row["works_on_weekend"] else "companies_not_working_weekends"
        counts_dict[key_name] = row["company_count"]

    json_results['res5_work_analysis'] = counts_dict

    # 5. Записываем результаты в отчёт
    if "companies_working_weekends" in counts_dict:
        write_report_line(f"Компаний, работающих в выходные: {counts_dict['companies_working_weekends']}")
    else:
        write_report_line("Компаний, работающих в выходные: 0")

    if "companies_not_working_weekends" in counts_dict:
        write_report_line(f"Компаний, НЕ работающих в выходные: {counts_dict['companies_not_working_weekends']}")
    else:
        write_report_line("Компаний, НЕ работающих в выходные: 0")

    # Сохранение
    with open(data_file, "w", encoding="utf-8") as f:
        json.dump(json_results, f, indent=4, ensure_ascii=False)

    # write_report_line(f"\nДанные для графиков сохранены в: {data_file}")

    spark.stop()

if __name__ == "__main__":
    main()