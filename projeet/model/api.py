import os
import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from rapidfuzz import fuzz, process

# 1. إعداد تطبيق FastAPI
app = FastAPI(
    title="Medical Spell Checker API",
    description="API لتصحيح الأخطاء الإملائية لأسماء الأدوية باللغتين العربية والإنجليزية",
    version="1.0.0"
)

# السماح لجميع التطبيقات والمواقع بالاتصال بالـ API (CORS)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

CSV_FILE_NAME = 'medicines.csv'

def load_data_from_csv():
    if not os.path.exists(CSV_FILE_NAME):
        raise HTTPException(status_code=500, detail=f"ملف البيانات '{CSV_FILE_NAME}' غير موجود في السيرفر.")
    return pd.read_csv(CSV_FILE_NAME, encoding='utf-8-sig')

# 2. تعريف شكل البيانات المدخلة (Request Body)
class MedicineInput(BaseModel):
    name: str

# 3. إنشاء الـ Endpoint الخاص بالتصحيح
@app.post("/correct")
def correct_medicine(input_data: MedicineInput):
    user_input = input_data.name.strip()
    
    if not user_input:
        raise HTTPException(status_code=400, detail="برجاء إدخال اسم دواء صالح")
    
    df = load_data_from_csv()
    
    # فحص لغة المدخلات (عربي أم إنجليزي)
    is_arabic = any("\u0600" <= char <= "\u06FF" for char in user_input)

    if is_arabic:
        choices = df['medication_name_AR'].dropna().astype(str).tolist()
        match = process.extractOne(user_input, choices, scorer=fuzz.WRatio)
        if match:
            correct_name_ar, score, _ = match
            row = df[df['medication_name_AR'] == correct_name_ar]
            correct_name_en = row['medication_name'].values[0] if not row.empty else "غير متوفر"
        else:
            raise HTTPException(status_code=404, detail="لم يتم العثور على نتائج")
    else:
        choices = df['medication_name'].dropna().astype(str).tolist()
        match = process.extractOne(user_input, choices, scorer=fuzz.WRatio)
        if match:
            correct_name_en, score, _ = match
            row = df[df['medication_name'] == correct_name_en]
            correct_name_ar = row['medication_name_AR'].values[0] if not row.empty else "غير متوفر"
        else:
            raise HTTPException(status_code=404, detail="لم يتم العثور على نتائج")

    # حد الأمان للقبول
    if score < 50:
        return {
            "status": "not_found",
            "message": "لم يتم العثور على دواء مشابه قريب في الداتا",
            "score": float(f"{score:.1f}")
        }

    # النتيجة المسترجعة بصيغة JSON
    return {
        "status": "success",
        "input_name": user_input,
        "correct_name_en": correct_name_en,
        "correct_name_ar": correct_name_ar,
        "match_score": float(f"{score:.1f}")
    }
