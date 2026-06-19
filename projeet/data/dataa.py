import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()

# =========================================================
# CONFIG
# =========================================================

PHARM_COUNTS = {
    "Seif Pharmacy": 78,
    "El Dawlia Pharmacy": 59,
    "Al Ezaby Pharmacy": 72,
    "Cairo Pharmacy": 69,
    "Misr Pharmacy": 53,
    "El Safa Pharmacy": 59,
    "Shifa Pharmacy": 66,
    "El Hayat Pharmacy": 63,
    "El Nour Pharmacy": 76,
    "El Amal Pharmacy": 83
}

START_DATE = datetime(2025, 1, 1)
END_DATE = datetime(2026, 5, 31)

WAREHOUSE_COUNT = 9
CLIENT_COUNT = 5000
ORDER_COUNT = 15000
EXCHANGE_COUNT = 3946
MAX_SALES_ROWS = 50000
# =========================================================
# UNIQUE 5-DIGIT ID GENERATOR
# =========================================================

current_id = 10000

def generate_unique_id():
    global current_id
    current_id += 1
    return current_id

# =========================================================
# MEDICATION MASTER
# =========================================================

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
    ("Ventolin inhaler", "Inhaler", "Respiratory"),
    ("Augmentin 625 mg", "Tablets", "Antibiotic"),
    ("Omepak 20 mg", "Capsules", "Gastro"),
    ("Controloc 40 mg", "Tablets", "Gastro"),
    ("Nexium 40 mg", "Capsules", "Gastro"),
    ("Buscopan 10 mg", "Tablets", "Gastro"),
    ("Fluconazole 150 mg", "Capsules", "Antifungal"),
    ("Acivirax 400 mg", "Tablets", "Antiviral"),
    ("Vitamin D3 5000 IU", "Capsules", "Supplements"),
    ("Concor 5 mg", "Tablet", "Cardiology"),
    ("Norvasc 10 mg", "Tablet", "Cardiology"),
    ("Lipitor 20 mg", "Tablet", "Cardiology"),
    ("Xyzal 5 mg", "Tablet", "Allergy"),
    ("Claritine 10 mg", "Tablet", "Allergy"),
    ("Mucosol syrup", "Syrup", "Respiratory"),
    ("Pulmicort inhaler", "Inhaler", "Respiratory"),
    ("Betnovate cream", "Cream", "Dermatology"),
    ("Skinoren cream", "Cream", "Dermatology"),
    ("Nizoral shampoo", "Cosmetic", "Cosmetics"),
    ("Head & Shoulders", "Cosmetic", "Cosmetics"),
    ("Voltfast sachet", "Powder", "Painkiller"),
    ("Tramal 50 mg", "Capsule", "Painkiller"),
    ("Zovirax cream", "Cream", "Antiviral"),
    ("Valtrex 500 mg", "Tablet", "Antiviral"),
    ("Amaryl 4 mg", "Tablet", "Diabetes"),
    ("Janumet 50/1000", "Tablet", "Diabetes"),
    ("Lasix 40 mg", "Tablet", "Cardiology"),
    ("Crestor 10 mg", "Tablet", "Cardiology"),
    ("Klacid 500 mg", "Tablet", "Antibiotic"),
    ("Suprax 400 mg", "Capsule", "Antibiotic"),
    ("Flagyl 500 mg", "Tablet", "Antiprotozoal"),
    ("Dexatobrin", "Eye Drops", "Opthalmic"),
    ("Systane Ultra", "Eye Drops", "Opthalmic"),
    ("Symbicort turbohaler", "Inhaler", "Respiratory"),
    ("Bronchicum", "Syrup", "Respiratory"),
    ("Fenistil gel", "Gel", "Allergy"),
    ("Panadol Joint", "Tablet", "Painkiller"),
    ("Naprosyn 500 mg", "Tablet", "Painkiller"),
    ("Milga", "Tablet", "Vitamins"),
    ("Caltrate 600", "Tablet", "Supplements"),
    ("Osteocare", "Tablet", "Supplements"),
    ("Pantogar", "Capsule", "Hair Care"),
    ("Priorin N", "Capsule", "Hair Care"),
    ("Minoxidil 5%", "Spray", "Hair Care"),
    ("Listerine Zero", "Mouthwash", "Oral Care"),
    ("Sensodyne Repair", "Toothpaste", "Oral Care"),
    ("Stugeron 25 mg", "Tablet", "CNS"),
    ("Betaserc 24 mg", "Tablet", "CNS"),
    ("Cipralex 10 mg", "Tablet", "CNS"),
    ("Xanax 0.5 mg", "Tablet", "CNS"),
    ("Dogmatil 50 mg", "Capsule", "CNS"),
    ("No-Spa 40 mg", "Tablet", "Antispasmodic"),
    ("Buscopan Plus", "Tablet", "Antispasmodic"),
    ("Rowachol", "Capsule", "Urology"),
    ("Cystone", "Tablet", "Urology"),
    ("Daflon 500 mg", "Tablet", "Vascular"),
    ("Cyclo-3-Fort", "Capsule", "Vascular"),
    ("Reparil Gel", "Gel", "Anti-inflammatory"),
    ("Megamox 1g", "Tablet", "Antibiotic"),
    ("Curam 1g", "Tablet", "Antibiotic"),
    ("Zinnat 500 mg", "Tablet", "Antibiotic"),
    ("Vidrop", "Drops", "Vitamins"),
    ("Feroglobin B12", "Syrup", "Vitamins"),
    ("Marcofen 400 mg", "Tablet", "Painkiller"),
    ("Adol 500 mg", "Tablet", "Painkiller")
]

medications = []

for i, med in enumerate(base_medications, start=1):

    med_name = med[0]

    if random.random() < 0.005:
        med_name = med_name.lower()

    medications.append({

        "medication_id": i,

        "medication_name": med_name,

        "medication_type": med[1],

        "category": med[2],

        "manufacturer": fake.company()
    })

med_df = pd.DataFrame(medications)

med_df.to_csv(
    "T_MEDICATION.csv",
    index=False
)

print("Medication table generated")

# =========================================================
# PHARMACIES
# =========================================================

areas = [
    "Nasr City",
    "Maadi",
    "Heliopolis",
    "New Cairo",
    "Giza",
    "6 October",
    "Shorouk",
    "Badr",
    "Dokki",
    "Mohandessin"
]

pharmacies = []

for i, pharm_name in enumerate(
    PHARM_COUNTS.keys(),
    start=1
):

    pharmacies.append({

        "pharm_id": i,

        "pharm_name": pharm_name,

        "phone": fake.phone_number(),

        "address": fake.address(),

        "area": random.choice(areas),

        "discount_percent":
            random.randint(5, 20)
    })

pharm_df = pd.DataFrame(pharmacies)

pharm_df.to_csv(
    "T_PHARM_INFO.csv",
    index=False
)

print("Pharmacy table generated")

# =========================================================
# WAREHOUSES
# =========================================================

warehouses = []

for i in range(1, WAREHOUSE_COUNT + 1):

    warehouses.append({

        "warehouse_id":
            generate_unique_id(),

        "warehouse_code":
            f"WH{i:03}",

        "phone":
            fake.phone_number(),

        "address":
            fake.address(),

        "area":
            random.choice(areas)
    })

warehouse_df = pd.DataFrame(warehouses)

warehouse_df.to_csv(
    "T_WAREHOUSE.csv",
    index=False
)

print("Warehouse table generated")

# =========================================================
# WAREHOUSE INVENTORY
# =========================================================

warehouse_inventory = []

base_price_map = {}

for med in medications:

    base_price_map[
        med["medication_id"]
    ] = round(
        random.uniform(20, 500),
        2
    )

for _, wh in warehouse_df.iterrows():

    for med in medications:

        warehouse_price = round(

            base_price_map[
                med["medication_id"]
            ] * random.uniform(0.90, 1.10),

            2
        )

        if random.random() < 0.05:
            qty = random.randint(1, 15)
        else:
                qty = random.randint(500, 10000)

        warehouse_inventory.append({

        "w_inventory_id":
        generate_unique_id(),

        "warehouse_id":
        wh["warehouse_id"],

        "warehouse_code":
        wh["warehouse_code"],

        "medication_id":
        med["medication_id"],

        "medication_name":
        med["medication_name"],

        "category":
        med["category"],

        "price_per_unit":
        warehouse_price,

        "quantity":
        qty
})

warehouse_inventory_df = pd.DataFrame(
    warehouse_inventory
)

warehouse_inventory_df.to_csv(
    "T_WAREHOUSE_INVENTORY.csv",
    index=False
)

print("Warehouse inventory generated")

# =========================================================
# PHARM INVENTORY
# =========================================================

inventory = []

warehouse_ids = warehouse_df[
    "warehouse_id"
].tolist()

for pharm_id, (
    pharm_name,
    med_count
) in enumerate(
    PHARM_COUNTS.items(),
    start=1
):

    selected_meds = random.sample(
        medications,
        min(med_count, len(medications))
    )

    selected_warehouses = random.sample(
        warehouse_ids,
        random.randint(3, 5)
    )

    for med in selected_meds:

        movement_type = random.choices(

            [
                "Fast Moving",
                "Slow Moving",
                "Dead Stock"
            ],

            weights=[60, 30, 10]

        )[0]

        # expiry logic

        expiry_case = random.random()

        if expiry_case < 0.08:

            expiry_date = datetime.today() - timedelta(
                days=random.randint(1, 180)
            )

        elif expiry_case < 0.20:

            expiry_date = datetime.today() + timedelta(
                days=random.randint(1, 30)
            )

        elif expiry_case < 0.35:

            expiry_date = datetime.today() + timedelta(
                days=random.randint(31, 50)
            )

        else:

            expiry_date = datetime.today() + timedelta(
                days=random.randint(51, 700)
            )

        # stock quantity

        if movement_type == "Dead Stock":

            quantity = random.randint(150, 400)

        elif movement_type == "Slow Moving":

            quantity = random.randint(80, 200)

        else:

            quantity = random.randint(20, 80)

        # negative stock

        if random.random() < 0.03:

            quantity = random.randint(-5, -1)

        # cheapest warehouse

        available_rows = warehouse_inventory_df[
            (
                warehouse_inventory_df["medication_id"]
                == med["medication_id"]
            )
            &
            (
                warehouse_inventory_df["warehouse_id"]
                .isin(selected_warehouses)
            )
        ]
        if available_rows.empty:
            continue
        selected_row = available_rows.sort_values(
            by="price_per_unit"
        ).iloc[0]

        warehouse_price = float(
            selected_row["price_per_unit"]
        )

        sell_price = round(
            warehouse_price * random.uniform(1.15, 1.40),
            2
        )

        inventory.append({

            "inventory_id":
                generate_unique_id(),

            "pharm_id":
                pharm_id,

            "pharm_name":
                pharm_name,

            "warehouse_id":
                selected_row["warehouse_id"],

            "warehouse_code":
                selected_row["warehouse_code"],

            "medication_id":
                med["medication_id"],

            "medication_name":
                med["medication_name"],

            "medication_type":
                med["medication_type"],

            "category":
                med["category"],

            "warehouse_price":
                warehouse_price,

            "price_sell":
                sell_price,

            "movement_type":
                movement_type,

            "quantity":
                quantity,

            "availability":
                "Available"
                if quantity > 0
                else "Out of Stock",

            "date_in":
                fake.date_between(
                    start_date=START_DATE,
                    end_date=END_DATE
                ),

            "date_expiry":
                expiry_date.date()
        })

inventory_df = pd.DataFrame(inventory)

inventory_df.to_csv(
    "T_PHARM_INVENTORY.csv",
    index=False
)

print("Pharmacy inventory generated")

# =========================================================
# CLIENTS
# =========================================================

clients = []

for i in range(1, CLIENT_COUNT + 1):

    clients.append({

        "client_id":
            generate_unique_id(),

        "client_name":
            fake.name(),

        "phone":
            fake.phone_number(),

        "email":
            fake.email()
            if random.random() > 0.05
            else None
    })

client_df = pd.DataFrame(clients)

client_df.to_csv(
    "T_CLIENT.csv",
    index=False
)

print("Clients generated")

# =========================================================
# ORDERS
# =========================================================

orders = []

statuses = [
    "Pending",
    "Completed",
    "Cancelled"
]

client_ids = client_df[
    "client_id"
].tolist()

for i in range(ORDER_COUNT):

    pharm_id = random.randint(
        1,
        len(PHARM_COUNTS)
    )

    pharm_name = list(
        PHARM_COUNTS.keys()
    )[pharm_id - 1]

    orders.append({

        "order_id":
            generate_unique_id(),

        "client_id":
            random.choice(client_ids),

        "pharm_id":
            pharm_id,

        "pharm_name":
            pharm_name,

        "order_date":
            fake.date_between(
                start_date=datetime(2024, 1, 1),
                end_date=END_DATE
            ),

        "status":
            random.choices(
                statuses,
                weights=[10, 80, 10]
            )[0]
    })

orders_df = pd.DataFrame(orders)

orders_df.to_csv(
    "T_ORDERS.csv",
    index=False
)

print("Orders generated")

# =========================================================
# FAST SALES + ORDER DETAILS
# =========================================================

sales = []
order_details = []

# تجهيز inventory حسب الصيدلية
inventory_by_pharm = {
    pid: df.to_dict("records")
    for pid, df in inventory_df.groupby("pharm_id")
}
def movement_weight(x):
    if x["movement_type"] == "Fast Moving":
        return 5
    elif x["movement_type"] == "Slow Moving":
        return 2
    else:
        return 0.3  # dead stock almost never sells
# تجهيز weighted inventory مرة واحدة فقط
weighted_inventory_by_pharm = {}

for pharm_id, items in inventory_by_pharm.items():

    weighted_items = []

    for item in items:

        movement = item["movement_type"]

        if movement == "Fast Moving":
            weight = 10

        elif movement == "Slow Moving":
            weight = 3

        else:
            weight = 1

        weight = movement_weight(item)
        weighted_items.extend([item] * int(weight * 3))

    weighted_inventory_by_pharm[pharm_id] = weighted_items

# =========================================================
# GENERATE SALES
# =========================================================

sales_counter = 0

orders_records = orders_df.to_dict("records")

print("Orders:", len(orders_records))
print("Pharm inventories:", {k: len(v) for k, v in weighted_inventory_by_pharm.items()})

for order in orders_records:

    if sales_counter >= MAX_SALES_ROWS:
        break

    pharm_id = order["pharm_id"]

    weighted_inventory = weighted_inventory_by_pharm.get(pharm_id, [])

    if not weighted_inventory:
        continue

    item_count = random.randint(2, 5)

    sampled_items = random.choices(
        weighted_inventory,
        k=item_count
    )

    order_total = 0

    for row in sampled_items:

        if sales_counter >= MAX_SALES_ROWS:
            break

        quantity = random.randint(1, 5)
        unit_price = float(row["price_sell"])
        total = round(quantity * unit_price, 2)

        order_total += total

        sale_id = generate_unique_id()

        # SALES
        sales.append({
            "sale_id": sale_id,
            "order_id": order["order_id"],
            "client_id": order["client_id"],
            "pharm_id": pharm_id,
            "pharm_name": order["pharm_name"],
            "inventory_id": row["inventory_id"],
            "warehouse_id": row["warehouse_id"],
            "medication_id": row["medication_id"],
            "medication_name": row["medication_name"],
            "quantity_ordered": quantity,
            "price_per_unit": unit_price,
            "total_sales": total,
            "date_out": order["order_date"]
        })

        # ORDER DETAILS (item level)
        order_details.append({
            "order_detail_id": generate_unique_id(),
            "order_id": order["order_id"],
            "sale_id": sale_id,
            "client_id": order["client_id"],
            "pharm_id": pharm_id,
            "pharm_name": order["pharm_name"],
            "warehouse_id": row["warehouse_id"],
            "warehouse_code": row["warehouse_code"],
            "inventory_id": row["inventory_id"],
            "medication_id": row["medication_id"],
            "medication_name": row["medication_name"],
            "medication_type": row["medication_type"],
            "category": row["category"],
            "quantity": quantity,
            "unit_price": unit_price,
            "line_total": total,
            "order_date": order["order_date"]
        })

        sales_counter += 1

    # ORDER TOTAL (مرة واحدة)
    order_details.append({
        "order_detail_id": generate_unique_id(),
        "order_id": order["order_id"],
        "sale_id": None,
        "client_id": order["client_id"],
        "pharm_id": pharm_id,
        "pharm_name": order["pharm_name"],
        "warehouse_id": None,
        "warehouse_code": None,
        "inventory_id": None,
        "medication_id": None,
        "medication_name": "ORDER_TOTAL",
        "medication_type": None,
        "category": None,
        "quantity": None,
        "unit_price": None,
        "line_total": order_total,
        "order_date": order["order_date"]
    })
# =========================================================
# SAVE FILES
# =========================================================

sales_df = pd.DataFrame(sales)

sales_df.to_csv(
    "SALES.csv",
    index=False
)

order_details_df = pd.DataFrame(order_details)

order_details_df.to_csv(
    "T_ORDER_DETAILS.csv",
    index=False
)

print("Sales generated successfully")
print("Total Sales Rows:", len(sales_df))
print("Total Order Details Rows:", len(order_details_df))

# =========================================================
# EXCHANGE BETWEEN PHARMACIES
# =========================================================

exchange = []

exchange_status = [
    "Pending",
    "Approved",
    "Rejected",
    "Completed"
]

for i in range(EXCHANGE_COUNT):

    from_pharm = random.randint(
        1,
        len(PHARM_COUNTS)
    )

    to_pharm = random.randint(
        1,
        len(PHARM_COUNTS)
    )

    while from_pharm == to_pharm:

        to_pharm = random.randint(
            1,
            len(PHARM_COUNTS)
        )

    sender_inventory = inventory_df[
        inventory_df["pharm_id"]
        == from_pharm
    ]

    row = sender_inventory.sample(1).iloc[0]

    discount = pharm_df[
        pharm_df["pharm_id"]
        == from_pharm
    ].iloc[0]["discount_percent"]

    price_after_discount = round(

        float(row["price_sell"])
        * (1 - discount / 100),

        2
    )

    exchange.append({

        "request_id":
            generate_unique_id(),

        "from_pharm_id":
            from_pharm,

        "from_pharm_name":
            list(
                PHARM_COUNTS.keys()
            )[from_pharm - 1],

        "to_pharm_id":
            to_pharm,

        "to_pharm_name":
            list(
                PHARM_COUNTS.keys()
            )[to_pharm - 1],

        "inventory_id":
            row["inventory_id"],

        "warehouse_id":
            row["warehouse_id"],

        "medication_id":
            row["medication_id"],

        "medication_name":
            row["medication_name"],

        "quantity_requested":
            random.randint(1, 20),

        "price_sell":
            row["price_sell"],

        "discount_percent":
            discount,

        "price_after_discount":
            price_after_discount,

        "request_date":
            fake.date_between(
                start_date=START_DATE,
                end_date=END_DATE
            ),

        "status":
            random.choice(exchange_status)
    })

exchange_df = pd.DataFrame(exchange)

exchange_df.to_csv(
    "T_EXCHANGE_PHARM.csv",
    index=False
)

print("Exchange generated")

# =========================================================
# FINAL SUMMARY
# =========================================================

print("\n========== DATA SUMMARY ==========")

print("Total Medications:",
    len(med_df))

print("Total Pharmacies:",
    len(pharm_df))

print("Total Warehouses:",
    len(warehouse_df))

print("Total Warehouse Inventory:",
    len(warehouse_inventory_df))

print("Total Pharmacy Inventory:",
    len(inventory_df))

print("Total Clients:",
    len(client_df))

print("Total Orders:",
    len(orders_df))

print("Total Sales:",
    len(sales_df))

print("Total Order Details:",
    len(order_details_df))

print("Total Exchanges:",
    len(exchange_df))

print(
    "\nAll realistic pharmacy datasets generated successfully"
)