import pandas as pd
import random
import numpy as np
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()

# --------------------------
# CONFIG
# --------------------------
PHARM_COUNTS = {
    "Seif Pharmacy": 854,
    "El Dawlia Pharmacy": 887,
    "Al Ezaby Pharmacy": 1100,
    "Cairo Pharmacy": 749,
    "Misr Pharmacy": 1280,
    "El Safa Pharmacy": 976,
    "Shifa Pharmacy": 1100,
    "El Hayat Pharmacy": 1150,
    "El Nour Pharmacy": 645,
    "El Amal Pharmacy": 987
}

WAREHOUSE_COUNT = 9
CLIENT_COUNT = 7000
SALES_COUNT = 51638
EXCHANGE_COUNT = 8946

# --------------------------
# MEDICATION MASTER LIST
# --------------------------
base_medications = [
    ("Panadol Extra", "Tablets", "Painkiller"),
    ("Brufen", "Tablets", "Painkiller"),
    ("Cataflam", "Tablets", "Painkiller"),
    ("Augmentin", "Tablets", "Antibiotic"),
    ("Amoxicillin", "Capsules", "Antibiotic"),
    ("Voltaren", "Gel", "Painkiller"),
    ("Zyrtec", "Tablets", "Allergy"),
    ("Congestal", "Tablets", "Cold & Flu"),
    ("Vitamin C", "Tablets", "Supplements"),
    ("Omega 3", "Soft Gel Capsules", "Supplements"),
    ("Cetaphil Cleanser", "Cleanser", "Skin Care"),
    ("Nivea Cream", "Cream", "Skin Care"),
    ("La Roche Posay", "Cream", "Skin Care"),
    ("Bepanthen", "Cream", "Skin Care"),
    ("Vaseline Lotion", "Lotion", "Skin Care"),
    ("Johnson Shampoo", "Shampoo", "Hair Care"),
    ("Dove Soap", "Soap", "Personal Care"),
    ("Sensodyne", "Toothpaste", "Oral Care"),
    ("Paracetamol", "Tablets", "Painkiller"),
    ("Insulin", "Injection", "Diabetes"),
    ("Alphamylase 80 ml syrup", "Syrup", "ENT"),
    ("Maxilase 100 ml syrup", "Syrup", "ENT"),
    ("Newbezim 20 tab", "Enteric Film Coated Tablets", "Anti-inflammatory"),
    ("Flamogen 30 tab", "Enteric Coated Tablet", "Anti-inflammatory"),
    ("AGGREX 75 mg 10 tab", "Tablets", "Cardiology"),
    ("Rivo 75 mg 30 tab", "Chewable tablets", "Cardiology"),
    ("Aspocid 75 mg 20 tab", "Tablets", "Cardiology"),
    ("Cetal 120 mg syrup", "Syrup", "Painkiller"),
    ("Paracetamol 500 mg", "Tablets", "Painkiller"),
    ("Doliprane 1000 mg", "Tablets", "Painkiller"),
    ("Cataflam 25 mg", "Tablets", "Painkiller"),
    ("Voltaren 50 mg", "Enteric Coated tablets", "Painkiller"),
    ("Brufen 400 mg", "Tablets", "Painkiller"),
    ("Ketofan 75 mg", "Capsules", "Painkiller"),
    ("Zyrtec syrup", "Syrup", "Allergy"),
    ("Aerius 5 mg", "Tablets", "Allergy"),
    ("Telfast 180 mg", "Tablets", "Allergy"),
    ("Augmentin 625 mg", "Tablets", "Antibiotic"),
    ("Augmentin syrup", "Suspension", "Antibiotic"),
    ("Amoxicillin 500 mg", "Capsules", "Antibiotic"),
    ("Clindamycin 300 mg", "Capsules", "Antibiotic"),
    ("Azithromycin 500 mg", "Tablets", "Antibiotic"),
    ("Ciprofloxacin 500 mg", "Tablets", "Antibiotic"),
    ("Omepak 20 mg", "Capsules", "Gastro"),
    ("Controloc 40 mg", "Tablets", "Gastro"),
    ("Nexium 40 mg", "Capsules", "Gastro"),
    ("Buscopan 10 mg", "Tablets", "Gastro"),
    ("Duphalac syrup", "Syrup", "Gastro"),
    ("Lacteol Fort", "Capsules", "Gastro"),
    ("Fluconazole 150 mg", "Capsules", "Antifungal"),
    ("Diflucan 150 mg", "Capsules", "Antifungal"),
    ("Acivirax 400 mg", "Tablets", "Antiviral"),
    ("Oseltamivir 75 mg", "Capsules", "Antiviral"),
    ("Vitamin C 1000 mg", "Tablets", "Vitamins"),
    ("Omega 3", "Capsules", "Vitamins"),
    ("Cetaphil Cleanser", "Cosmetic", "Cosmetics"),
    ("Nivea Cream", "Cosmetic", "Cosmetics"),
    ("La Roche Posay Cleanser", "Cosmetic", "Cosmetics"),
    ("Bepanthen Cream", "Cosmetic", "Cosmetics"),
    ("Johnson Baby Shampoo", "Cosmetic", "Cosmetics"),
    ("Gaviscon syrup", "Syrup", "Gastro"),
    ("Spasmo Digestin", "Tablets", "Gastro"),
    ("Colona 135 mg", "Tablets", "Gastro"),
    ("Antinal 200 mg", "Capsules", "Gastro"),
    ("Imodium 2 mg", "Capsules", "Gastro"),
    ("Ventolin inhaler", "Inhaler", "Respiratory"),
    ("Seretide inhaler", "Inhaler", "Respiratory"),
    ("Flixotide inhaler", "Inhaler", "Respiratory"),
    ("Otrivin nasal drops", "Drops", "ENT"),
    ("Nasacort nasal spray", "Spray", "ENT"),
    ("Betaserc 16 mg", "Tablets", "ENT"),
    ("Daktarin oral gel", "Gel", "Antifungal"),
    ("Diflucan 150 mg", "Capsules", "Antifungal"),
    ("Canesten cream", "Cream", "Antifungal"),
    ("Lamisil cream", "Cream", "Antifungal"),
    ("Insulin Lantus", "Injection", "Diabetes"),
    ("Novorapid insulin", "Injection", "Diabetes"),
    ("Glucophage 850 mg", "Tablets", "Diabetes"),
    ("Diamicron 60 mg", "Tablets", "Diabetes"),
    ("Amaryl 2 mg", "Tablets", "Diabetes"),
    ("Zincovit", "Tablets", "Supplements"),
    ("Centrum", "Tablets", "Supplements"),
    ("Vitamin D3 5000 IU", "Capsules", "Supplements"),
    ("Omega 3 capsules", "Soft Gel Capsules", "Supplements"),
    ("Feroglobin", "Capsules", "Supplements"),("Euthyrox 50 mcg", "Tablet", "Endocrine"),
    ("Thyroxine 100 mcg", "Tablet", "Endocrine"),
    ("Glucophage XR 1000 mg", "Tablet", "Diabetes"),
    ("Januvia 100 mg", "Tablet", "Diabetes"),
    ("Forxiga 10 mg", "Tablet", "Diabetes"),
    ("Atacand 16 mg", "Tablet", "Cardiology"),
    ("Concor 5 mg", "Tablet", "Cardiology"),
    ("Norvasc 10 mg", "Tablet", "Cardiology"),
    ("Plavix 75 mg", "Tablet", "Cardiology"),
    ("Lipitor 20 mg", "Tablet", "Cardiology"),
    ("Xyzal 5 mg", "Tablet", "Allergy"),
    ("Claritine 10 mg", "Tablet", "Allergy"),
    ("Allerfin syrup", "Syrup", "Allergy"),
    ("Fucidin cream", "Cream", "Antibiotic"),
    ("Fucicort cream", "Cream", "Antibiotic"),
    ("Dalacin C 300 mg", "Capsule", "Antibiotic"),
    ("Suprax 400 mg", "Capsule", "Antibiotic"),
    ("Flagyl 500 mg", "Tablet", "Antiprotozoal"),
    ("Entocid tablets", "Tablet", "Antiprotozoal"),
    ("Losec 20 mg", "Capsule", "Gastro"),
    ("Rennie tablets", "Tablet", "Gastro"),
    ("Motilium 10 mg", "Tablet", "Gastro"),
    ("Eucarbon tablets", "Tablet", "Gastro"),
    ("Mucosol syrup", "Syrup", "Respiratory"),
    ("Bisolvon syrup", "Syrup", "Respiratory"),
    ("Pulmicort inhaler", "Inhaler", "Respiratory"),
    ("Betnovate cream", "Cream", "Dermatology"),
    ("Elocom cream", "Cream", "Dermatology"),
    ("Skinoren cream", "Cream", "Dermatology"),
    ("Nizoral shampoo", "Cosmetic", "Cosmetics"),
    ("Head & Shoulders", "Cosmetic", "Cosmetics"),
    ("Sebamed cleanser", "Cosmetic", "Cosmetics"),
    ("Seven Seas Omega 3", "Capsule", "Supplement"),
    ("Neurobion tablets", "Tablet", "Supplement"),
    ("Magnesium Plus", "Tablet", "Supplement"),
    ("Voltfast sachet", "Powder", "Painkiller"),
    ("Ketolac ampoule", "Injection", "Painkiller"),
    ("Tramal 50 mg", "Capsule", "Painkiller"),
    ("Zovirax cream", "Cream", "Antiviral"),
    ("Valtrex 500 mg", "Tablet", "Antiviral"),
    ("Canesten vaginal cream", "Cream", "Antifungal"),
    ("Mycospor cream", "Cream", "Antifungal"),("Amaryl 4 mg", "Tablet", "Diabetes"),
    ("Janumet 50/1000", "Tablet", "Diabetes"),
    ("Daonil 5 mg", "Tablet", "Diabetes"),
    ("Exforge 10/160", "Tablet", "Cardiology"),
    ("Capoten 25 mg", "Tablet", "Cardiology"),
    ("Lasix 40 mg", "Tablet", "Cardiology"),
    ("Aldactone 100 mg", "Tablet", "Cardiology"),
    ("Plavix 75 mg", "Tablet", "Cardiology"),
    ("Crestor 10 mg", "Tablet", "Cardiology"),
    ("Nexium 40 mg", "Tablet", "Gastro"),
    ("Gaviscon Advance", "Syrup", "Gastro"),
    ("Maalox Plus", "Suspension", "Gastro"),
    ("Spasmo-Canulase", "Capsule", "Gastro"),
    ("Motilium 10 mg", "Tablet", "Gastro"),
    ("Duspatalin 200 mg", "Capsule", "Gastro"),
    ("Klacid 500 mg", "Tablet", "Antibiotic"),
    ("Dalacin C 300 mg", "Capsule", "Antibiotic"),
    ("Suprax 400 mg", "Capsule", "Antibiotic"),
    ("Flagyl 500 mg", "Tablet", "Antiprotozoal"),
    ("Vibramycin 100 mg", "Capsule", "Antibiotic"),
    ("Flixonase spray", "Spray", "ENT"),
    ("Otrivin Adult", "Drops", "ENT"),
    ("Dexatobrin", "Eye Drops", "Opthalmic"),
    ("Visine", "Eye Drops", "Opthalmic"),
    ("Systane Ultra", "Eye Drops", "Opthalmic"),
    ("Ventolin inhaler", "Inhaler", "Respiratory"),
    ("Symbicort turbohaler", "Inhaler", "Respiratory"),
    ("Singulair 10 mg", "Tablet", "Respiratory"),
    ("Solvin 8 mg", "Tablet", "Respiratory"),
    ("Bronchicum", "Syrup", "Respiratory"),
    ("Claritine 10 mg", "Tablet", "Allergy"),
    ("Zyrtec 10 mg", "Tablet", "Allergy"),
    ("Telfast 180 mg", "Tablet", "Allergy"),
    ("Fenistil gel", "Gel", "Allergy"),
    ("Celestamine", "Syrup", "Allergy"),
    ("Panadol Joint", "Tablet", "Painkiller"),
    ("Cataflam 50 mg", "Tablet", "Painkiller"),
    ("Voltaren 100 mg", "Suppository", "Painkiller"),
    ("Naprosyn 500 mg", "Tablet", "Painkiller"),
    ("Mobitil 15 mg", "Tablet", "Painkiller"),
    ("Neurobion", "Injection", "Vitamins"),
    ("Milga", "Tablet", "Vitamins"),
    ("Centrum with Lutein", "Tablet", "Supplements"),
    ("Caltrate 600", "Tablet", "Supplements"),
    ("Osteocare", "Tablet", "Supplements"),
    ("Royal Vit G", "Capsule", "Supplements"),
    ("Euthyrox 50 mcg", "Tablet", "Endocrine"),
    ("Thyroxin 100 mcg", "Tablet", "Endocrine"),
    ("Elocom cream", "Cream", "Dermatology"),
    ("Betaderm cream", "Cream", "Dermatology"),
    ("Fucidin ointment", "Ointment", "Dermatology"),
    ("Kenacomb cream", "Cream", "Dermatology"),
    ("Daktacort", "Cream", "Dermatology"),
    ("Bioderma Sebium", "Cleanser", "Skin Care"),
    ("La Roche Effaclar", "Gel", "Skin Care"),
    ("Vichy Liftactiv", "Cream", "Skin Care"),
    ("Nivea Sunblock", "Lotion", "Skin Care"),
    ("Pantogar", "Capsule", "Hair Care"),
    ("Priorin N", "Capsule", "Hair Care"),
    ("Minoxidil 5%", "Spray", "Hair Care"),
    ("Johnson's Baby Oil", "Oil", "Personal Care"),
    ("Dettol Liquid", "Antiseptic", "Personal Care"),
    ("Listerine Zero", "Mouthwash", "Oral Care"),
    ("Sensodyne Repair", "Toothpaste", "Oral Care"),
    ("Oral-B Pro-Expert", "Toothpaste", "Oral Care"),
    ("Canesten 100 mg", "Vaginal Tab", "Antifungal"),
    ("Diflucan 150 mg", "Capsule", "Antifungal"),
    ("Terbinafine 250 mg", "Tablet", "Antifungal"),
    ("Lamisil Cream", "Cream", "Antifungal"),
    ("Itracan 100 mg", "Capsule", "Antifungal"),
    ("Stugeron 25 mg", "Tablet", "CNS"),
    ("Betaserc 24 mg", "Tablet", "CNS"),
    ("Cipralex 10 mg", "Tablet", "CNS"),
    ("Xanax 0.5 mg", "Tablet", "CNS"),
    ("Dogmatil 50 mg", "Capsule", "CNS"),
    ("No-Spa 40 mg", "Tablet", "Antispasmodic"),
    ("Buscopan Plus", "Tablet", "Antispasmodic"),
    ("Visceralgyne", "Syrup", "Antispasmodic"),
    ("Rowachol", "Capsule", "Urology"),
    ("Uralyt-U", "Granules", "Urology"),
    ("Cystone", "Tablet", "Urology"),
    ("Proscar 5 mg", "Tablet", "Urology"),
    ("Tamsulin 0.4 mg", "Capsule", "Urology"),
    ("Daflon 500 mg", "Tablet", "Vascular"),
    ("Hemostop 500 mg", "Tablet", "Vascular"),
    ("Cyclo-3-Fort", "Capsule", "Vascular"),
    ("Reparil Gel", "Gel", "Anti-inflammatory"),
    ("Alphachymotrypsin", "Injection", "Anti-inflammatory"),
    ("Maxilase", "Syrup", "Anti-inflammatory"),
    ("Strepsils Honey", "Lozenges", "ENT"),
    ("Larypro", "Tablet", "ENT"),
    ("Orosol", "Mouth Spray", "ENT"),
    ("Megamox 1g", "Tablet", "Antibiotic"),
    ("Curam 1g", "Tablet", "Antibiotic"),
    ("Ciprofar 500 mg", "Tablet", "Antibiotic"),
    ("Tarivid 200 mg", "Tablet", "Antibiotic"),
    ("Zinnat 500 mg", "Tablet", "Antibiotic"),
    ("One-Alpha 0.25", "Capsule", "Vitamins"),
    ("Vidrop", "Drops", "Vitamins"),
    ("Feroglobin B12", "Syrup", "Vitamins"),
    ("Hematilla", "Capsule", "Vitamins"),
    ("Marcofen 400 mg", "Tablet", "Painkiller"),
    ("Adol 500 mg", "Tablet", "Painkiller")
]


categories = [
    "Painkiller", "Antibiotic", "Cosmetics", "Supplement",
    "Diabetes", "Gastro", "Respiratory", "ENT",
    "Antifungal", "Antiviral", "Cardiology",
    "Allergy", "Cold & Flu", "Anti-inflammatory","Endocrine", "Antiprotozoal", "Dermatology"
]

types = [
    "Tablet", "Capsule", "Syrup", "Injection",
    "Cream", "Gel", "Inhaler", "Drops", "Spray", "Cosmetic"
]

# create 500 unique meds
medications = []

medications = []

for i, med in enumerate(base_medications):

    med_name = med[0]
    med_type = med[1]
    med_category = med[2]

    # dirty duplicates
    if random.random() < 0.04:
        med_name = med_name.lower()

    if random.random() < 0.03:
        med_name = med_name.upper()

    if random.random() < 0.02:
        med_type = None

    medications.append({
        "medication_id": i,
        "medication_name": med_name,
        "medication_type": med_type,
        "category": med_category,
        "manufacturer": fake.company()
    })

med_df = pd.DataFrame(medications)
med_df.to_csv("T_MEDICATION.csv", index=False)

print("Medication done")


# --------------------------
# PHARM INFO
# --------------------------
pharmacies = []

for i, pharm in enumerate(PHARM_COUNTS.keys(), start=1):
    pharmacies.append({
        "pharm_id": i,
        "pharm_name": random.choice(["El Amal Pharmacy", "El Dawlia Pharmacy", "Al Ezaby Pharmacy", "Cairo Pharmacy", "Misr Pharmacy", "El Safa Pharmacy", "Shifa Pharmacy", "El Hayat Pharmacy", "El Nour Pharmacy", "El Amal Pharmacy"]),
        "phone": fake.phone_number(),
        "address": fake.address(),
        "discount_percent": random.randint(5,20),
        "area": random.choice(["Cairo", "Nasr City", "Maadi", "Heliopolis", "Giza", "6th of October", "5th Settlement", "New Cairo", "Shorouk", "Badr"])
    })

pharm_df = pd.DataFrame(pharmacies)
pharm_df.to_csv("T_PHARM_INFO.csv", index=False)

print("Pharmacy info done")
# --------------------------
# WAREHOUSE INVENTORY
# --------------------------
warehouse_inventory = []
wid = 1

# نخزن أسعار كل دواء من جميع المخازن
# الشكل:
# {
#   medication_id: [price1, price2, price3, ...]
# }
warehouse_price_map = {}

# سعر أساسي ثابت لكل دواء
base_price_map = {}

for med in medications:
    base_price_map[med["medication_id"]] = round(
        random.uniform(20, 200), 2
    )

# كل مخزن يحتوي على نفس الأدوية
# وكل دواء يظهر مرة واحدة فقط داخل كل مخزن
for warehouse_id in range(1, WAREHOUSE_COUNT + 1):

    warehouse_name = f"WH{warehouse_id:03}"

    # نلف على كل الأدوية مباشرة (بدون sample / بدون choices)
    for med in medications:

        # السعر الأساسي للدواء
        base_price = base_price_map[med["medication_id"]]

        # اختلاف بسيط بين المخازن فقط ±10%
        price_per_unit = round(
            base_price * random.uniform(0.90, 1.10),
            2
        )

        # تخزين كل الأسعار لنفس الدواء من جميع المخازن
        if med["medication_id"] not in warehouse_price_map:
            warehouse_price_map[med["medication_id"]] = []

        warehouse_price_map[med["medication_id"]].append(price_per_unit)

        warehouse_inventory.append({
            "w_inventory_id": wid,
            "warehouse_id": warehouse_id,
            "warehouse_name": warehouse_name,
            "medication_id": med["medication_id"],
            "category": med["category"],
            "medication_name": med["medication_name"],
            "price_per_unit": price_per_unit,
            "quantity": random.randint(50, 5000)
        })

        wid += 1

warehouse_inventory_df = pd.DataFrame(warehouse_inventory)
warehouse_inventory_df.to_csv("T_WAREHOUSE_INVENTORY.csv", index=False)

print("Warehouse inventory done")
# --------------------------# --------------------------
# --------------------------
# PHARM INVENTORY (FIXED)
# --------------------------
inventory = []
inventory_id = 1

# توزيع المخازن على الصيدليات
pharmacy_warehouse_map = {}
all_warehouses = list(range(1, WAREHOUSE_COUNT + 1))

for pharm_id in range(1, len(PHARM_COUNTS) + 1):

    pharmacy_warehouse_map[pharm_id] = random.sample(
        all_warehouses,
        random.randint(3, 5)
    )


for pharm_id, (pharm_name, count) in enumerate(PHARM_COUNTS.items(), start=1):

    pharmacy_warehouses = pharmacy_warehouse_map[pharm_id]

    selected_meds = random.sample(
        medications,
        min(count, len(medications))
    )

    for med in selected_meds:

        quantity = random.randint(-5, 300) if random.random() < 0.05 else random.randint(0, 300)

        expiry = datetime.today() + timedelta(days=random.randint(-300, 700))

        available_prices = []

        # ✅ نجيب السعر الحقيقي من warehouse_inventory_df
        for wh_id in pharmacy_warehouses:

            match = warehouse_inventory_df[
                (warehouse_inventory_df["warehouse_id"] == wh_id) &
                (warehouse_inventory_df["medication_id"] == med["medication_id"])
            ]

            if not match.empty:
                row = match.iloc[0]

                available_prices.append({
                    "warehouse_id": wh_id,
                    "warehouse_name": row["warehouse_name"],
                    "warehouse_price": float(row["price_per_unit"])
                })

        # لو مفيش سعر (حالة نادرة)
        if not available_prices:
            continue

        # اختيار أرخص مخزن
        selected_warehouse = min(
            available_prices,
            key=lambda x: x["warehouse_price"]
        )

        warehouse_price = selected_warehouse["warehouse_price"]

        # نسبة الربح
        profit_margin = random.uniform(0.15, 0.40)

        price_sell = round(
            warehouse_price * (1 + profit_margin),
            2
        )

        inventory.append({
            "inventory_id": inventory_id,
            "pharm_id": pharm_id,
            "pharm_name": pharm_name,

            # ✅ مخزن حقيقي
            "warehouse_id": selected_warehouse["warehouse_id"],
            "warehouse_name": selected_warehouse["warehouse_name"],

            "medication_id": med["medication_id"],
            "medication_name": med["medication_name"],
            "medication_type": med["medication_type"],
            "category": med["category"],

            # ✅ نفس سعر المخزن
            "warehouse_price": warehouse_price,
            "price_sell": price_sell,

            "quantity": quantity,
            "availability": "Available" if quantity > 0 else "Out of Stock",
            "date_expiry": expiry.date(),
            "date_in": fake.date_between(start_date="-2y", end_date="today")
        })

        inventory_id += 1


inventory_df = pd.DataFrame(inventory)
inventory_df.to_csv("T_PHARM_INVENTORY.csv", index=False)

print("Pharmacy inventory done")
# --------------------------# --------------------------
# WAREHOUSE
# --------------------------
warehouses = []

areas = [
    "Cairo", "Giza", "October", "Alexandria",
    "Mansoura", "Zagazig", "Suez",
    "Ismailia", "Port Said"
]

for i in range(1, WAREHOUSE_COUNT + 1):
    warehouses.append({
        "warehouse_id": i,
        "warehouse_name": f"WH{i:03}",
        "phone": fake.phone_number(),
        "address": fake.address(),
        "area": areas[(i - 1) % len(areas)]
    })

warehouse_df = pd.DataFrame(warehouses)
warehouse_df.to_csv("T_WAREHOUSE.csv", index=False)

print("Warehouse done")


# --------------------------
# CLIENTS
# --------------------------
clients = []

for i in range(1, CLIENT_COUNT + 1):
    clients.append({
        "client_id": i,
        "client_name": fake.name(),
        "email": fake.email() if random.random() > 0.05 else None,
        "phone": fake.phone_number()
    })

client_df = pd.DataFrame(clients)
client_df.to_csv("T_CLIENT.csv", index=False)

print("Clients done")


# --------------------------
# ORDERS
# --------------------------
ORDER_COUNT = 12000
orders = []

order_statuses = ["Pending", "Completed", "Cancelled"]

for i in range(1, ORDER_COUNT + 1):

    client_id = random.randint(1, CLIENT_COUNT)
    pharm_id = random.randint(1, len(PHARM_COUNTS))

    # نجيب اسم الصيدلية الحقيقي
    pharm_name = list(PHARM_COUNTS.keys())[pharm_id - 1]

    order_date = fake.date_between(start_date="-1y", end_date="today")

    orders.append({
        "order_id": i,
        "client_id": client_id,
        "pharm_id": pharm_id,
        "pharm_name": pharm_name,
        "order_date": order_date,
        "status": random.choices(
            order_statuses,
            weights=[10, 80, 10]
        )[0]
    })

orders_df = pd.DataFrame(orders)
orders_df.to_csv("Orders.csv", index=False)

print("Orders CSV generated")


# --------------------------
# SALES
# --------------------------

sales = []
sale_id_counter = 1

for order in orders:

    order_id   = order["order_id"]
    client_id  = order["client_id"]
    pharm_id   = order["pharm_id"]
    pharm_name = order["pharm_name"]
    sale_date  = order["order_date"]

    # مخزون الصيدلية
    pharm_inventory = inventory_df[
        inventory_df["pharm_id"] == pharm_id
    ]

    # لو مفيش مخزون → skip
    if pharm_inventory.empty:
        continue

    # كل order فيه من 1 لـ 5 منتجات
    num_items = random.randint(1, 5)

    # نختار أدوية بدون تكرار
    sampled_rows = pharm_inventory.sample(
        n=min(num_items, len(pharm_inventory)),
        replace=False
    )

    for _, row in sampled_rows.iterrows():

        medication_id   = row["medication_id"]
        medication_name = row["medication_name"]
        price_sell      = float(row["price_sell"])

        # كمية الطلب
        quantity = random.randint(1, 10)

        total_sales = round(quantity * price_sell, 2)

        sales.append({
            "sale_id": sale_id_counter,
            "order_id": order_id,
            "client_id": client_id,
            "pharm_id": pharm_id,
            "pharm_name": pharm_name,

            "medication_id": medication_id,
            "medication_name": medication_name,

            "date_out": sale_date,
            "quantity_ordered": quantity,
            "price_per_unit": price_sell,
            "total_sales": total_sales
        })

        sale_id_counter += 1


# تحويل لـ DataFrame
sales_df = pd.DataFrame(sales)

# حفظ
sales_df.to_csv("T_SALES.csv", index=False)

print("Sales done ✅")

# --------------------------
# EXCHANGE BETWEEN PHARMACIES
# --------------------------
exchange = []

exchange_statuses = ["Pending", "Approved", "Rejected", "Completed"]

for i in range(1, EXCHANGE_COUNT + 1):

    from_pharm = random.randint(1, len(PHARM_COUNTS))
    to_pharm   = random.randint(1, len(PHARM_COUNTS))

    while to_pharm == from_pharm:
        to_pharm = random.randint(1, len(PHARM_COUNTS))

    sender_inventory = inventory_df[
        inventory_df["pharm_id"] == from_pharm
    ]

    if not sender_inventory.empty:
        row = sender_inventory.sample(1).iloc[0]

        medication_id   = row["medication_id"]
        medication_name = row["medication_name"]

        # ✅ السعر الحقيقي
        price_sell = float(row["price_sell"])

    else:
        medication_id   = "Unknown"
        medication_name = "Unknown"
        price_sell      = round(random.uniform(20, 200), 2)

    # ✅ الخصم من جدول الصيدليات
    pharm_row = pharm_df[
    pharm_df["pharm_id"] == from_pharm
]
    

    if not pharm_row.empty:
        discount_percent = float(pharm_row.iloc[0]["discount_percent"])
    else:
        discount_percent = random.randint(5, 20)

    # ✅ السعر بعد الخصم
    price_after_discount = round(
        price_sell * (1 - discount_percent / 100), 2
    )

    exchange.append({
        "request_id": i,

        "from_pharm_id": from_pharm,
        "from_pharm_name": list(PHARM_COUNTS.keys())[from_pharm - 1],

        "to_pharm_id": to_pharm,
        "to_pharm_name": list(PHARM_COUNTS.keys())[to_pharm - 1],

        "medication_id": medication_id,
        "medication_name": medication_name,


        "price_sell": price_sell,
        "discount_percent": discount_percent,
        "price_after_discount": price_after_discount,

        "status": random.choice(exchange_statuses),
    })

exchange_df = pd.DataFrame(exchange)
exchange_df.to_csv("T_EXCHANGE_PHARM.csv", index=False)

print("Exchange done")
print("All CSV files generated successfully")