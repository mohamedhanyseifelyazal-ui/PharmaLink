Fact Tables
Fact_Sales
يجمع:
pharmacy.sales topic
pharmacy.orders topic
pharmacy.order.details topic
الأعمدة لأنهم جميعاً يمثلون عملية البيع.
sales_key

date_key
pharmacy_key
medication_key
warehouse_key
client_key
sale_id
order_id
order_detail_id
quantity
unit_price
line_total
total_sales
order_status
<!-- _____________________________________________________ -->
Fact_Inventory
يجمع:
pharmacy.inventory.updates
warehouse.inventory.updates
pharmacy.expiry.alerts
 لأن الاتنين مرتبطين مخزون. والصلاحية.
الأعمدة
inventory_key
date_key
pharmacy_key
warehouse_key
medication_key
inventory_id
w_inventory_id
quantity
warehouse_price
selling_price
availability
movement_type
stock_source
PHARMACY
WAREHOUSE

<!-- _____________________________________________ -->
Fact_Exchange
pharmacy.exchange topic
الأعمدة
event_key
date_key
from_pharmacy_key
to_pharmacy_key
warehouse_key
medication_key
event_type
request_id
quantity
days_left
discount_percent
price_after_discount
status
event_type
EXCHANGE_REQUESTED
EXCHANGE_APPROVED
EXCHANGE_COMPLETED
EXCHANGE_REJECTED

PHARMACY_EXPIRY_ALERT topic 
<!-- _________________________________ -->
Fact_DLQ
dlq_key
date_key
original_topic
error_message
payload
