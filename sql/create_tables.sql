CREATE TABLE IF NOT EXISTS sales_data (
    order_id INT PRIMARY KEY,
    product VARCHAR(100),
    category VARCHAR(100),
    quantity INT,
    price NUMERIC,
    order_date DATE
);

CREATE TABLE IF NOT EXISTS transformed_sales AS
SELECT * FROM sales_data WHERE 1=0;
