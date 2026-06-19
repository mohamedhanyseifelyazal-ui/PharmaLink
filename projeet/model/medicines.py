import os
import pandas as pd
import gradio as gr
from rapidfuzz import fuzz, process

df = pd.read_csv(r'medicines.csv')

# اسم ملف الـ CSV الخاص بك (تأكد أنه في نفس المجلد مع هذا الكود)
CSV_FILE_NAME = 'medicines.csv'

# دالة لقراءة البيانات من ملف الـ CSV
def load_data_from_csv():
    if not os.path.exists(CSV_FILE_NAME):
        # في حال عدم وجود الملف، سيتم إنشاء ملف تجريبي تلقائياً لنفس الأسماء السابقة
        print(f"تنبيه: الملف '{CSV_FILE_NAME}' غير موجود. سيتم إنشاء ملف تجريبي.")
        dummy_data = {
            "medication_name": ["Panadol Extra", "Brufen", "Cataflam", "Augmentin"],
            "medication_name_AR": ["بنادول اكسترا", "بروفين", "كاتافلام", "اوغمنتين"]
        }
        df = pd.DataFrame(dummy_data)
        df.to_csv(CSV_FILE_NAME, index=False, encoding='utf-8-sig')
        return df
    
    # قراءة ملف الـ CSV الخاص بك مع دعم الحروف العربية بشكل صحيح
    return pd.read_csv(CSV_FILE_NAME, encoding='utf-8-sig')

# دالة التصحيح الذكية القارئة من الـ CSV
def medical_spell_checker(user_input):
    if not user_input or not user_input.strip():
        return "برجاء إدخال اسم الدواء أولاً", "", ""
    
    user_input = user_input.strip()
    
    # قراءة البيانات مباشرة من الملف (لضمان التقاط أي تعديل تجريه على الملف)
    df = load_data_from_csv()
    
    # فحص لغة المدخلات (عربي أم إنجليزي)
    is_arabic = any("\u0600" <= char <= "\u06FF" for char in user_input)

    if is_arabic:
        # البحث في عمود الأسماء العربية
        choices = df['medication_name_AR'].dropna().astype(str).tolist()
        match = process.extractOne(user_input, choices, scorer=fuzz.WRatio)
        if match:
            correct_name_ar, score, _ = match
            # جلب الاسم الإنجليزي المقابل
            row = df[df['medication_name_AR'] == correct_name_ar]
            correct_name_en = row['medication_name'].values[0] if not row.empty else "غير متوفر"
        else:
            return "لم يتم العثور على نتائج", "", ""
    else:
        # البحث في عمود الأسماء الإنجليزية
        choices = df['medication_name'].dropna().astype(str).tolist()
        match = process.extractOne(user_input, choices, scorer=fuzz.WRatio)
        if match:
            correct_name_en, score, _ = match
            # جلب الاسم العربي المقابل
            row = df[df['medication_name'] == correct_name_en]
            correct_name_ar = row['medication_name_AR'].values[0] if not row.empty else "غير متوفر"
        else:
            return "لم يتم العثور على نتائج", "", ""

    # حد الأمان للقبول (أقل من 50% يعني الاسم بعيد جداً)
    if score < 50:
        return "لم يتم العثور على دواء مشابه قريب في الداتا", "غير متوفر", f"{score:.1f}%"

    return correct_name_en, correct_name_ar, f"{score:.1f}%"

# بناء الواجهة الرسومية باستخدام Gradio
with gr.Blocks(theme=gr.themes.Soft(), title="مصحح الأدوية من ملف CSV") as demo:
    gr.Markdown("""
    #  مصحح أسماء الأدوية الذكي (نسخة ملف CSV)
    يقوم هذا النظام بالقراءة مباشرة من ملف الـ CSV الخاص بك واقتراح التعديل الصحيح فوراً.
    """)
    
    with gr.Row():
        with gr.Column():
            input_text = gr.Textbox(
                label="اكتب اسم الدواء بشكل تقريبي هنا", 
                placeholder="مثال: Banadol أو بندول...", 
                text_align="right"
            )
            submit_btn = gr.Button("تصحيح الاسم 🔎", variant="primary")
            
        with gr.Column():
            output_en = gr.Textbox(label="الاسم الصحيح بالإنجليزية (EN)", interactive=False)
            output_ar = gr.Textbox(label="الاسم الصحيح بالعربية (AR)", interactive=False, text_align="right")
            output_score = gr.Textbox(label="نسبة التطابق والقرابة النصية", interactive=False)
            
    # ربط الأحداث بالدالة
    submit_btn.click(fn=medical_spell_checker, inputs=input_text, outputs=[output_en, output_ar, output_score])
    input_text.submit(fn=medical_spell_checker, inputs=input_text, outputs=[output_en, output_ar, output_score])

if __name__ == "__main__":
    demo.launch()
