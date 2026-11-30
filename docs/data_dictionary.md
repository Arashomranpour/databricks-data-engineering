# Data dictionary

## Input files

All files are comma separated with a header row.

| File | Columns |
|---|---|
| `brands/brands.csv` | `brand_code`, `brand_name`, `category_code` |
| `category/category.csv` | `category_code`, `category_name` |
| `customers/customers.csv` | `customer_id`, `phone`, `country_code`, `country`, `state` |
| `date/date.csv` | `date` (`dd-MM-yyyy`), `year`, `day_name`, `quarter`, `week_of_year` |
| `products/products.csv` | `product_id`, `sku`, `category_code`, `brand_code`, `color`, `size`, `material`, `weight_grams`, `length_cm`, `width_cm`, `height_cm`, `rating_count` |
| `order_items/landing/order_items_YYYY-MM-DD.csv` | `dt`, `order_ts`, `customer_id`, `order_id`, `item_seq`, `product_id`, `quantity`, `unit_price_currency`, `unit_price`, `discount_pct`, `tax_amount`, `channel`, `coupon_code` |
| `employees/employees_dataset_large.csv` | `employee_id`, `first_name`, `last_name`, `full_name`, `age`, `department`, `job_title`, `location`, `salary`, `bonus`, `hire_date`, `years_experience`, `performance_score`, `email`, `phone`, `status` |

## Gold tables

### `fact_sales`
One row per order line. Key: `order_id`, `item_seq`.

| Column | Meaning |
|---|---|
| `gross_amount` | `quantity × unit_price`, in the order currency |
| `discount_amount` | `gross_amount × discount_pct / 100` |
| `net_amount` | `gross_amount − discount_amount + tax_amount` |
| `*_amount_usd` | The matching amount converted with `fx_rates` |
| `order_date`, `date_key`, `order_hour`, `day_part` | Time features |
| `has_coupon` | A coupon code was used |
| `lines_in_order` | Number of lines in the same order |
| `customer_order_number` | 1 for the customer's first order in the period, then 2, 3, ... |
| `is_repeat_order` | `customer_order_number > 1` |
| `is_known_customer` | The customer exists in `dim_customer` |

### `dim_product`
Product attributes joined with brand and category names, plus `weight_class` and `volume_cm3`.

### `dim_customer`
Customer location with a sales `region` derived from country and state, plus `has_phone`.

### `dim_date`
One row per calendar date with year, quarter, month, ISO week, weekday and `is_weekend`.

### `fx_rates`
`currency` and its `usd_rate`. Fixed, illustrative values.

### `customer_features`
One row per known customer.

| Column | Meaning |
|---|---|
| `recency_days` | Days between the last order and the newest order in the data |
| `order_count` | Distinct orders |
| `total_spend_usd` | Net spend in USD |
| `avg_discount_pct` | Average discount across order lines |
| `mobile_share` | Share of order lines placed in the mobile app |
| `r_score`, `m_score` | Quartile scores from 1 to 4 |
| `f_score` | 1 for one order, 2 for two, 3 for three or more |
| `segment` | `Champions`, `Loyal`, `Recent one-time`, `At risk` or `Lapsed one-time` |
