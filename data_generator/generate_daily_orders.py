#!/usr/bin/env python3
"""
Generate Daily Orders Script

Simulates an upstream source system producing new orders incrementally.
Reads existing customers and products, generates new orders, and appends
to the orders.csv file.

Usage:
    python data_generator/generate_daily_orders.py --run-date 2026-02-01 --num-orders 500
"""

import argparse
import csv
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path


def read_existing_ids(csv_path: Path, id_column: str) -> list:
    """Read IDs from a CSV file."""
    ids = []
    if not csv_path.exists():
        return ids

    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            ids.append(int(row[id_column]))

    return ids


def get_max_order_id(orders_path: Path) -> int:
    """Get the maximum order_id from existing orders file."""
    if not orders_path.exists():
        return 0

    max_id = 0
    with open(orders_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            order_id = int(row['order_id'])
            if order_id > max_id:
                max_id = order_id

    return max_id


def generate_timestamp_for_date(date_str: str) -> str:
    """
    Generate a random timestamp within the specified date.

    Args:
        date_str: Date in YYYY-MM-DD format

    Returns:
        Timestamp string in YYYY-MM-DD HH:MM:SS format
    """
    # Parse the date
    date = datetime.strptime(date_str, '%Y-%m-%d')

    # Random hour (0-23), minute (0-59), second (0-59)
    random_hour = random.randint(0, 23)
    random_minute = random.randint(0, 59)
    random_second = random.randint(0, 59)

    timestamp = date.replace(
        hour=random_hour,
        minute=random_minute,
        second=random_second
    )

    return timestamp.strftime('%Y-%m-%d %H:%M:%S')


def generate_daily_orders(
    customers_path: Path,
    products_path: Path,
    orders_path: Path,
    run_date: str,
    num_orders: int
) -> int:
    """
    Generate new daily orders and append to orders file.

    Args:
        customers_path: Path to customers.csv
        products_path: Path to products.csv
        orders_path: Path to orders.csv
        run_date: Run date in YYYY-MM-DD format
        num_orders: Number of orders to generate

    Returns:
        Number of orders generated
    """
    # Read existing customer and product IDs
    customer_ids = read_existing_ids(customers_path, 'customer_id')
    product_ids = read_existing_ids(products_path, 'product_id')

    if not customer_ids:
        raise ValueError(f"No customers found in {customers_path}")
    if not product_ids:
        raise ValueError(f"No products found in {products_path}")

    # Get max order_id to continue sequence
    max_order_id = get_max_order_id(orders_path)
    next_order_id = max_order_id + 1

    # Determine if we need to create the file (write header)
    file_exists = orders_path.exists()

    # Open file in append mode
    with open(orders_path, 'a', encoding='utf-8', newline='') as f:
        fieldnames = ['order_id', 'customer_id', 'product_id', 'quantity', 'order_timestamp']
        writer = csv.DictWriter(f, fieldnames=fieldnames)

        # Write header if file doesn't exist
        if not file_exists:
            writer.writeheader()

        # Generate and write orders
        for i in range(num_orders):
            order = {
                'order_id': next_order_id + i,
                'customer_id': random.choice(customer_ids),
                'product_id': random.choice(product_ids),
                'quantity': random.randint(1, 5),
                'order_timestamp': generate_timestamp_for_date(run_date)
            }
            writer.writerow(order)

    return num_orders


def main():
    """Main execution."""
    parser = argparse.ArgumentParser(
        description='Generate daily incremental orders'
    )
    parser.add_argument(
        '--run-date',
        type=str,
        default=datetime.now().strftime('%Y-%m-%d'),
        help='Run date in YYYY-MM-DD format (default: today)'
    )
    parser.add_argument(
        '--num-orders',
        type=int,
        default=500,
        help='Number of orders to generate (default: 500)'
    )
    parser.add_argument(
        '--customers-file',
        type=str,
        default='data/raw/customers.csv',
        help='Path to customers CSV (default: data/raw/customers.csv)'
    )
    parser.add_argument(
        '--products-file',
        type=str,
        default='data/raw/products.csv',
        help='Path to products CSV (default: data/raw/products.csv)'
    )
    parser.add_argument(
        '--orders-file',
        type=str,
        default='data/raw/orders.csv',
        help='Path to orders CSV (default: data/raw/orders.csv)'
    )

    args = parser.parse_args()

    customers_path = Path(args.customers_file)
    products_path = Path(args.products_file)
    orders_path = Path(args.orders_file)

    print(f"Generating daily orders for run_date={args.run_date}")
    print(f"Number of orders: {args.num_orders}")
    print(f"Customers file: {customers_path}")
    print(f"Products file: {products_path}")
    print(f"Orders file: {orders_path}")
    print("-" * 80)

    try:
        # Validate inputs
        if not customers_path.exists():
            print(f"ERROR: Customers file not found: {customers_path}", file=sys.stderr)
            return 1

        if not products_path.exists():
            print(f"ERROR: Products file not found: {products_path}", file=sys.stderr)
            return 1

        # Get starting order_id
        max_existing_id = get_max_order_id(orders_path)
        print(f"Max existing order_id: {max_existing_id}")
        print(f"New order_ids will start from: {max_existing_id + 1}")

        # Generate orders
        count = generate_daily_orders(
            customers_path,
            products_path,
            orders_path,
            args.run_date,
            args.num_orders
        )

        # Get new max
        new_max_id = get_max_order_id(orders_path)

        print(f"\n✓ Successfully generated {count} orders")
        print(f"Order IDs: {max_existing_id + 1} to {new_max_id}")
        print(f"Orders appended to: {orders_path}")

        return 0

    except Exception as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1


if __name__ == '__main__':
    sys.exit(main())
