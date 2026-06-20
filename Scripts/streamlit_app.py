import streamlit as st
from snowflake.snowpark.context import get_active_session
import pandas as pd


# E-COMMERCE LAKEHOUSE DASHBOARD


st.set_page_config(
    page_title="E-Commerce Lakehouse Dashboard",
    page_icon="🛒",
    layout="wide",
)

session = get_active_session()

DATABASE = "ECOMMERCE_DB"
GOLD_SCHEMA = "GOLD"

FACT_ORDER_ITEMS = f"{DATABASE}.{GOLD_SCHEMA}.FACT_ORDER_ITEMS"
ORDER_SUMMARY = f"{DATABASE}.{GOLD_SCHEMA}.ORDER_SUMMARY"
DIM_PRODUCTS = f"{DATABASE}.{GOLD_SCHEMA}.DIM_PRODUCTS"
DIM_CUSTOMERS = f"{DATABASE}.{GOLD_SCHEMA}.DIM_CUSTOMERS"
DIM_SELLERS = f"{DATABASE}.{GOLD_SCHEMA}.DIM_SELLERS"
CUSTOMER_METRICS = f"{DATABASE}.{GOLD_SCHEMA}.CUSTOMER_METRICS"
SELLER_PERFORMANCE = f"{DATABASE}.{GOLD_SCHEMA}.SELLER_PERFORMANCE"
PRODUCT_PERFORMANCE = f"{DATABASE}.{GOLD_SCHEMA}.PRODUCT_PERFORMANCE"



# CUSTOM CSS


st.markdown(
    """
    <style>
        .main {
            background-color: #0f1117;
        }

        .block-container {
            padding-top: 1.5rem;
            padding-left: 4rem;
            padding-right: 4rem;
            padding-bottom: 2rem;
        }

        .dashboard-title {
            font-size: 2.2rem;
            font-weight: 700;
            color: #FFD700;
            text-align: center;
            margin-bottom: 0.2rem;
        }

        .dashboard-subtitle {
            text-align: center;
            color: #aaaaaa;
            font-size: 0.95rem;
            margin-bottom: 1.5rem;
        }

        .kpi-box {
            background: linear-gradient(135deg, #1e2130, #2a2f45);
            border: 1px solid #3a3f55;
            border-radius: 12px;
            padding: 1.2rem 1rem;
            text-align: center;
            margin-bottom: 1rem;
            min-height: 115px;
            box-shadow: 0 4px 14px rgba(0,0,0,0.20);
        }

        .kpi-label {
            font-size: 0.78rem;
            color: #888;
            text-transform: uppercase;
            letter-spacing: 0.08em;
            margin-bottom: 0.4rem;
        }

        .kpi-value {
            font-size: 1.8rem;
            font-weight: 700;
            color: #FFD700;
        }

        .kpi-value.green {
            color: #00e096;
        }

        .kpi-value.blue {
            color: #60b4ff;
        }

        .kpi-value.orange {
            color: #ff9f43;
        }

        .kpi-value.pink {
            color: #fd79a8;
        }

        .section-header {
            font-size: 1.15rem;
            font-weight: 600;
            color: #FFD700;
            border-left: 4px solid #FFD700;
            padding-left: 0.6rem;
            margin: 1.5rem 0 0.8rem;
        }

        .small-note {
            color: #8d93a4;
            font-size: 0.82rem;
        }
    </style>
    """,
    unsafe_allow_html=True,
)



# HELPER FUNCTIONS


@st.cache_data(ttl=300)
def run_query(query):
    return session.sql(query).to_pandas()


def safe_value(value, default=0):
    if pd.isna(value):
        return default
    return value


def format_money(value):
    return f"₹ {float(safe_value(value)):,.2f}"


def format_number(value):
    return f"{int(safe_value(value)):,}"


# HEADER


st.markdown(
    '<div class="dashboard-title">E-Commerce Lakehouse Analytics</div>',
    unsafe_allow_html=True,
)

st.markdown(
    """
    <div class="dashboard-subtitle">
        E-Commerce Operations Dashboard
        &nbsp;|&nbsp;
        Databricks + Amazon S3 + Snowflake + Streamlit
    </div>
    """,
    unsafe_allow_html=True,
)



# SIDEBAR FILTERS


st.sidebar.header("Dashboard Filters")
st.sidebar.caption("Filters apply to KPI cards and fact-table charts.")

df_status_options = run_query(
    f"""
    SELECT DISTINCT "order_status" AS ORDER_STATUS
    FROM {FACT_ORDER_ITEMS}
    WHERE "order_status" IS NOT NULL
    ORDER BY ORDER_STATUS
    """
)

status_options = []

if not df_status_options.empty:
    status_options = df_status_options["ORDER_STATUS"].tolist()

selected_statuses = st.sidebar.multiselect(
    "Order Status",
    options=status_options,
    default=status_options,
)

df_date_range = run_query(
    f"""
    SELECT
        MIN(TO_DATE("purchase_timestamp")) AS MIN_DATE,
        MAX(TO_DATE("purchase_timestamp")) AS MAX_DATE
    FROM {FACT_ORDER_ITEMS}
    """
)

min_date = None
max_date = None

if not df_date_range.empty:
    min_date = df_date_range.loc[0, "MIN_DATE"]
    max_date = df_date_range.loc[0, "MAX_DATE"]

selected_date_range = None

if pd.notna(min_date) and pd.notna(max_date):
    selected_date_range = st.sidebar.date_input(
        "Purchase Date Range",
        value=(
            pd.to_datetime(min_date).date(),
            pd.to_datetime(max_date).date(),
        ),
        min_value=pd.to_datetime(min_date).date(),
        max_value=pd.to_datetime(max_date).date(),
    )

if st.sidebar.button("Refresh Dashboard Data"):
    st.cache_data.clear()
    st.rerun()



# BUILD FILTERS


filter_conditions = []

if selected_statuses and len(selected_statuses) < len(status_options):
    safe_statuses = [
        "'" + str(status).replace("'", "''") + "'"
        for status in selected_statuses
    ]

    filter_conditions.append(
        f'"order_status" IN ({", ".join(safe_statuses)})'
    )

if selected_date_range:
    if isinstance(selected_date_range, tuple) and len(selected_date_range) == 2:
        start_date, end_date = selected_date_range
    else:
        start_date = selected_date_range
        end_date = selected_date_range

    filter_conditions.append(
        f"""
        TO_DATE("purchase_timestamp")
        BETWEEN '{start_date.isoformat()}'
        AND '{end_date.isoformat()}'
        """
    )

fact_where = ""

if filter_conditions:
    fact_where = "WHERE " + " AND ".join(filter_conditions)

fact_where_alias = ""

if filter_conditions:
    alias_conditions = []

    for condition in filter_conditions:
        condition = condition.replace(
            '"order_status"',
            'f."order_status"',
        )

        condition = condition.replace(
            '"purchase_timestamp"',
            'f."purchase_timestamp"',
        )

        alias_conditions.append(condition)

    fact_where_alias = "WHERE " + " AND ".join(alias_conditions)



# KPI DATA


df_kpi = run_query(
    f"""
    SELECT
        COUNT(DISTINCT "order_id") AS TOTAL_ORDERS,
        COUNT(*) AS TOTAL_LINE_ITEMS,
        COALESCE(SUM("total_amount"), 0) AS TOTAL_REVENUE,
        COALESCE(AVG("total_amount"), 0) AS AVG_ITEM_VALUE,
        COALESCE(AVG("review_score"), 0) AS AVG_REVIEW_SCORE,
        COALESCE(AVG("delivery_days"), 0) AS AVG_DELIVERY_DAYS,
        COALESCE(AVG("on_time_flag") * 100, 0) AS ON_TIME_DELIVERY_RATE,
        COALESCE(SUM("delay_flag"), 0) AS DELAYED_DELIVERIES
    FROM {FACT_ORDER_ITEMS}
    {fact_where}
    """
)

if df_kpi.empty:
    st.warning("No data is available for the selected filters.")
    st.stop()

total_orders = safe_value(df_kpi.loc[0, "TOTAL_ORDERS"])
total_line_items = safe_value(df_kpi.loc[0, "TOTAL_LINE_ITEMS"])
total_revenue = safe_value(df_kpi.loc[0, "TOTAL_REVENUE"])
avg_item_value = safe_value(df_kpi.loc[0, "AVG_ITEM_VALUE"])
avg_review_score = safe_value(df_kpi.loc[0, "AVG_REVIEW_SCORE"])
avg_delivery_days = safe_value(df_kpi.loc[0, "AVG_DELIVERY_DAYS"])
on_time_delivery_rate = safe_value(df_kpi.loc[0, "ON_TIME_DELIVERY_RATE"])
delayed_deliveries = safe_value(df_kpi.loc[0, "DELAYED_DELIVERIES"])


# KPI CARDS


st.markdown(
    '<div class="section-header">Key Metrics</div>',
    unsafe_allow_html=True,
)

k1, k2, k3, k4, k5, k6 = st.columns(6)

k1.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">Total Orders</div>
        <div class="kpi-value">{format_number(total_orders)}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k2.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">Order Items</div>
        <div class="kpi-value blue">{format_number(total_line_items)}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k3.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">Total Revenue</div>
        <div class="kpi-value green">{format_money(total_revenue)}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k4.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">Average Item Value</div>
        <div class="kpi-value orange">{format_money(avg_item_value)}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k5.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">Average Review</div>
        <div class="kpi-value pink">{float(avg_review_score):.2f} / 5</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k6.markdown(
    f"""
    <div class="kpi-box">
        <div class="kpi-label">On-Time Delivery</div>
        <div class="kpi-value green">{float(on_time_delivery_rate):.1f}%</div>
    </div>
    """,
    unsafe_allow_html=True,
)

st.markdown(
    f"""
    <div class="small-note">
        Average delivery time: {float(avg_delivery_days):.1f} days
        &nbsp;|&nbsp;
        Delayed order items: {format_number(delayed_deliveries)}
    </div>
    """,
    unsafe_allow_html=True,
)

st.divider()



# DAILY REVENUE TREND + ORDER STATUS


col1, col2 = st.columns([3, 2])

with col1:
    st.markdown(
        '<div class="section-header">Daily Revenue Trend</div>',
        unsafe_allow_html=True,
    )

    df_daily_revenue = run_query(
        f"""
        SELECT
            TO_DATE("purchase_timestamp") AS PURCHASE_DATE,
            ROUND(SUM("total_amount"), 2) AS REVENUE
        FROM {FACT_ORDER_ITEMS}
        {fact_where}
        GROUP BY TO_DATE("purchase_timestamp")
        ORDER BY PURCHASE_DATE
        """
    )

    if not df_daily_revenue.empty:
        df_daily_revenue["PURCHASE_DATE"] = pd.to_datetime(
            df_daily_revenue["PURCHASE_DATE"]
        )

        st.line_chart(
            df_daily_revenue.set_index("PURCHASE_DATE")[["REVENUE"]]
        )
    else:
        st.info("No revenue data found.")

with col2:
    st.markdown(
        '<div class="section-header">Orders by Status</div>',
        unsafe_allow_html=True,
    )

    df_status = run_query(
        f"""
        SELECT
            COALESCE("order_status", 'Unknown') AS ORDER_STATUS,
            COUNT(DISTINCT "order_id") AS ORDER_COUNT
        FROM {FACT_ORDER_ITEMS}
        {fact_where}
        GROUP BY COALESCE("order_status", 'Unknown')
        ORDER BY ORDER_COUNT DESC
        """
    )

    if not df_status.empty:
        st.bar_chart(
            df_status.set_index("ORDER_STATUS")[["ORDER_COUNT"]]
        )
    else:
        st.info("No order-status data found.")

st.divider()


# CATEGORY REVENUE + PAYMENT INSTALLMENTS


col3, col4 = st.columns(2)

with col3:
    st.markdown(
        '<div class="section-header">Top Product Categories by Revenue</div>',
        unsafe_allow_html=True,
    )

    df_category = run_query(
        f"""
        SELECT
            COALESCE(
                p."product_category_name_english",
                p."product_category_name",
                'Unknown'
            ) AS PRODUCT_CATEGORY,
            ROUND(SUM(f."total_amount"), 2) AS REVENUE
        FROM {FACT_ORDER_ITEMS} f
        LEFT JOIN {DIM_PRODUCTS} p
            ON f."product_id" = p."product_id"
        {fact_where_alias}
        GROUP BY 1
        ORDER BY REVENUE DESC
        LIMIT 10
        """
    )

    if not df_category.empty:
        category_chart = {
            "height": 310,
            "mark": {
                "type": "bar",
                "color": "#fd79a8",
            },
            "encoding": {
                "x": {
                    "field": "REVENUE",
                    "type": "quantitative",
                    "axis": {
                        "title": "Revenue",
                    },
                },
                "y": {
                    "field": "PRODUCT_CATEGORY",
                    "type": "nominal",
                    "sort": "-x",
                    "axis": {
                        "title": None,
                        "labelLimit": 250,
                    },
                },
                "tooltip": [
                    {
                        "field": "PRODUCT_CATEGORY",
                        "type": "nominal",
                    },
                    {
                        "field": "REVENUE",
                        "type": "quantitative",
                        "format": ",.2f",
                    },
                ],
            },
        }

        st.vega_lite_chart(
            df_category,
            category_chart,
            use_container_width=True,
        )
    else:
        st.info("No category data found.")

with col4:
    st.markdown(
        '<div class="section-header">Payment Installments</div>',
        unsafe_allow_html=True,
    )

    df_installments = run_query(
        f"""
        SELECT
            COALESCE(
                TO_VARCHAR(ROUND("avg_installments")),
                'Unknown'
            ) AS INSTALLMENTS,
            COUNT(DISTINCT "order_id") AS ORDER_COUNT
        FROM {FACT_ORDER_ITEMS}
        {fact_where}
        GROUP BY 1
        ORDER BY TRY_TO_NUMBER(INSTALLMENTS)
        """
    )

    if not df_installments.empty:
        st.bar_chart(
            df_installments.set_index("INSTALLMENTS")[["ORDER_COUNT"]]
        )
    else:
        st.info("No installment data found.")

st.divider()



# TOP SELLERS + DELIVERY PERFORMANCE


col5, col6 = st.columns(2)

with col5:
    st.markdown(
        '<div class="section-header">Top 10 Sellers by Revenue</div>',
        unsafe_allow_html=True,
    )

    df_sellers = run_query(
        f"""
        SELECT
            sp."seller_id" AS SELLER_ID,
            COALESCE(ds."seller_city", 'Unknown') AS SELLER_CITY,
            COALESCE(ds."seller_state", 'Unknown') AS SELLER_STATE,
            ROUND(sp."total_revenue", 2) AS TOTAL_REVENUE,
            sp."total_orders" AS TOTAL_ORDERS,
            ROUND(sp."avg_review_score", 2) AS AVG_REVIEW_SCORE
        FROM {SELLER_PERFORMANCE} sp
        LEFT JOIN {DIM_SELLERS} ds
            ON sp."seller_id" = ds."seller_id"
        ORDER BY sp."total_revenue" DESC
        LIMIT 10
        """
    )

    if not df_sellers.empty:
        seller_chart = {
            "height": 320,
            "mark": {
                "type": "bar",
                "color": "#a29bfe",
            },
            "encoding": {
                "x": {
                    "field": "TOTAL_REVENUE",
                    "type": "quantitative",
                    "axis": {
                        "title": "Revenue",
                    },
                },
                "y": {
                    "field": "SELLER_ID",
                    "type": "nominal",
                    "sort": "-x",
                    "axis": {
                        "title": None,
                        "labelLimit": 240,
                    },
                },
                "tooltip": [
                    {
                        "field": "SELLER_ID",
                        "type": "nominal",
                    },
                    {
                        "field": "SELLER_CITY",
                        "type": "nominal",
                    },
                    {
                        "field": "SELLER_STATE",
                        "type": "nominal",
                    },
                    {
                        "field": "TOTAL_REVENUE",
                        "type": "quantitative",
                        "format": ",.2f",
                    },
                    {
                        "field": "TOTAL_ORDERS",
                        "type": "quantitative",
                    },
                    {
                        "field": "AVG_REVIEW_SCORE",
                        "type": "quantitative",
                        "format": ".2f",
                    },
                ],
            },
        }

        st.vega_lite_chart(
            df_sellers,
            seller_chart,
            use_container_width=True,
        )
    else:
        st.info("No seller-performance data found.")

with col6:
    st.markdown(
        '<div class="section-header">Delivery Performance</div>',
        unsafe_allow_html=True,
    )

    df_delivery = run_query(
        f"""
        SELECT
            CASE
                WHEN "delivered_date" IS NULL THEN 'Not Delivered'
                WHEN "on_time_flag" = 1 THEN 'On Time'
                WHEN "delay_flag" = 1 THEN 'Delayed'
                ELSE 'Other'
            END AS DELIVERY_STATUS,
            COUNT(DISTINCT "order_id") AS ORDER_COUNT
        FROM {FACT_ORDER_ITEMS}
        {fact_where}
        GROUP BY 1
        ORDER BY ORDER_COUNT DESC
        """
    )

    if not df_delivery.empty:
        st.bar_chart(
            df_delivery.set_index("DELIVERY_STATUS")[["ORDER_COUNT"]]
        )
    else:
        st.info("No delivery data found.")

st.divider()


# TOP CUSTOMERS + TOP PRODUCTS


left, right = st.columns(2)

with left:
    st.markdown(
        '<div class="section-header">Top Customers by Lifetime Spend</div>',
        unsafe_allow_html=True,
    )

    df_customers = run_query(
        f"""
        SELECT
            cm."customer_id" AS CUSTOMER_ID,
            COALESCE(dc."customer_city", 'Unknown') AS CUSTOMER_CITY,
            COALESCE(dc."customer_state", 'Unknown') AS CUSTOMER_STATE,
            cm."total_orders" AS TOTAL_ORDERS,
            ROUND(cm."total_spent", 2) AS TOTAL_SPENT,
            ROUND(cm."avg_order_value", 2) AS AVG_ORDER_VALUE,
            ROUND(cm."avg_review_score", 2) AS AVG_REVIEW_SCORE
        FROM {CUSTOMER_METRICS} cm
        LEFT JOIN {DIM_CUSTOMERS} dc
            ON cm."customer_id" = dc."customer_id"
        ORDER BY cm."total_spent" DESC
        LIMIT 10
        """
    )

    st.dataframe(
        df_customers,
        use_container_width=True,
        height=330,
    )

with right:
    st.markdown(
        '<div class="section-header">Top Products by Sales</div>',
        unsafe_allow_html=True,
    )

    df_products = run_query(
        f"""
        SELECT
            pp."product_id" AS PRODUCT_ID,
            COALESCE(
                dp."product_category_name_english",
                dp."product_category_name",
                'Unknown'
            ) AS PRODUCT_CATEGORY,
            pp."total_quantity" AS TOTAL_QUANTITY,
            ROUND(pp."total_sales", 2) AS TOTAL_SALES,
            ROUND(pp."avg_price", 2) AS AVG_PRICE,
            ROUND(pp."avg_review_score", 2) AS AVG_REVIEW_SCORE
        FROM {PRODUCT_PERFORMANCE} pp
        LEFT JOIN {DIM_PRODUCTS} dp
            ON pp."product_id" = dp."product_id"
        ORDER BY pp."total_sales" DESC
        LIMIT 10
        """
    )

    st.dataframe(
        df_products,
        use_container_width=True,
        height=330,
    )



# FOOTER


st.divider()

st.markdown(
    """
    <div style="text-align:center; color:#777; font-size:0.8rem;">
        E-Commerce Lakehouse
        &nbsp;|&nbsp;
        Built on Databricks + Amazon S3 + Snowflake + Streamlit
    </div>
    """,
    unsafe_allow_html=True,
)