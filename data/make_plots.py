import json
import os
import matplotlib.pyplot as plt

JSON_FILE = "data/output_2025-12-06_18-49-58/results.json"     # <-- укажите имя вашего JSON-файла
OUTPUT_DIR = "charts"

os.makedirs(OUTPUT_DIR, exist_ok=True)

with open(JSON_FILE, "r", encoding="utf-8") as f:
    data = json.load(f)

plt.figure(figsize=(7, 7))
labels = ["Сетевые", "Несетевые"]
sizes = [data["res1_net"]["network"], data["res1_net"]["non_network"]]
plt.pie(sizes, labels=labels, autopct="%1.1f%%")
plt.title("Сетевые vs Несетевые (круговая диаграмма)")
plt.savefig(f"{OUTPUT_DIR}/1_network_pie.png", dpi=200)
plt.close()

plt.figure(figsize=(10, 6))
names = [x["Name"] for x in data["res2_top10_net"]]
counts = [x["cnt"] for x in data["res2_top10_net"]]
plt.barh(names, counts)
plt.title("ТОП-10 сетевых брендов (горизонтальный график)")
plt.xlabel("Количество")
plt.tight_layout()
plt.savefig(f"{OUTPUT_DIR}/2_top10_networks.png", dpi=200)
plt.close()

plt.figure(figsize=(12, 7))
areas = [x["AdmArea"] for x in data["res3_top10_adm"]]
counts_areas = [x["cnt"] for x in data["res3_top10_adm"]]
plt.bar(areas, counts_areas)
plt.title("ТОП-10 округов по количеству компаний")
plt.xticks(rotation=65, ha="right")
plt.ylabel("Количество")
plt.tight_layout()
plt.savefig(f"{OUTPUT_DIR}/3_top10_districts.png", dpi=200)
plt.close()

plt.figure(figsize=(8, 5))
services = [x["TypeService"] for x in data["res4_top_services"]]
counts_services = [x["cnt"] for x in data["res4_top_services"]]
plt.bar(services, counts_services)
plt.title("Типы услуг (линейный график)")
plt.ylabel("Количество")
plt.xticks(rotation=25)
plt.tight_layout()
plt.savefig(f"{OUTPUT_DIR}/4_service_types_line.png", dpi=200)
plt.close()

plt.figure(figsize=(7, 5))
work = data["res5_work_analysis"].get("companies_working_weekends", 0)
not_work = data["res5_work_analysis"].get("companies_not_working_weekends", 0)
labels = ["Работают в выходные", "Не работают в выходные"]
values = [work, not_work]
plt.bar(labels, values)
plt.title("Работа по выходным")
plt.ylabel("Количество компаний")
plt.tight_layout()
plt.savefig(f"{OUTPUT_DIR}/5_weekend_companies.png", dpi=200)
plt.close()

print("Графики успешно сохранены в папку:", OUTPUT_DIR)
