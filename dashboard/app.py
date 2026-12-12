
from pathlib import Path
import glob

import pandas as pd
import plotly.express as px
import streamlit as st


# Define project and analytics directories
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "analytics"

# Configure the Streamlit page
st.set_page_config(
    page_title="NYC Taxi Analytics",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Define the dashboard color palette
COLORS = {
    "navy": "#263858",
    "steel": "#536F91",
    "teal": "#719DAA",
    "purple": "#8F91B8",
    "lavender": "#B9A9CA",
    "ice": "#C3D5DF",
    "blue_grey": "#D5DCE8",
    "pale": "#E7E5EF",
    "mint": "#E6F0F0",
}

# Define chart color sequences
PALETTE = [
    COLORS["navy"],
    COLORS["steel"],
    COLORS["teal"],
    COLORS["purple"],
    COLORS["lavender"],
    COLORS["ice"],
    COLORS["blue_grey"],
]

# Define colors for NYC boroughs
BOROUGH_COLORS = {
    "Manhattan": COLORS["navy"],
    "Queens": COLORS["teal"],
    "Brooklyn": COLORS["purple"],
    "Bronx": COLORS["steel"],
    "Staten Island": COLORS["lavender"],
    "EWR": COLORS["ice"],
    "Unknown": COLORS["blue_grey"],
}

# Define readable labels for quality flags
FLAG_LABELS = {
    "ZERO_DISTANCE": "Zero Distance",
    "UNKNOWN_RATECODE": "Unknown Rate",
}

# Apply the dashboard theme and text styling
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Vazirmatn:wght@400;500;600;700&display=swap');

    html, body, [class*="css"] {
        font-family: 'Vazirmatn', sans-serif;
    }

    .stApp {
        background: linear-gradient(
            135deg,
            #F6F7FA 0%,
            #EDF2F7 48%,
            #F1EFF7 100%
        );
    }

    [data-testid="stSidebar"] {
        background: linear-gradient(
            180deg,
            #263858 0%,
            #405D7C 55%,
            #536F91 100%
        );
    }

    [data-testid="stSidebar"] * {
        color: #FFFFFF !important;
    }

    .main-title {
        font-size: 2.35rem;
        font-weight: 700;
        color: #263858;
        margin-bottom: 0.2rem;
        text-align: right;
        direction: rtl;
    }

    .subtitle {
        color: #64748B;
        font-size: 1rem;
        margin-bottom: 1.5rem;
        text-align: right;
        direction: rtl;
    }

    .section-title {
        color: #263858;
        font-size: 1.3rem;
        font-weight: 700;
        margin-top: 1rem;
        margin-bottom: 0.7rem;
        text-align: right;
        direction: rtl;
    }

    .fa-text {
        direction: rtl;
        text-align: right;
        line-height: 1.9;
        color: #394761;
    }

    .info-note {
        background: #E7E5EF;
        border-left: 4px solid #8F91B8;
        border-radius: 8px;
        padding: 12px 16px;
        color: #394761;
        font-size: 0.9rem;
        margin: 12px 0;
        direction: rtl;
        text-align: right;
        line-height: 1.9;
    }

    [data-testid="stMetric"] {
        background: rgba(255,255,255,0.88);
        border: 1px solid #DCE4ED;
        border-radius: 14px;
        padding: 17px 18px;
        box-shadow: 0 3px 12px rgba(38,56,88,0.05);
    }

    [data-testid="stMetricLabel"] {
        color: #64748B;
        text-align: right;
        direction: rtl;
    }

    [data-testid="stMetricValue"] {
        color: #263858;
        font-weight: 700;
    }

    div[data-testid="stVerticalBlock"] > div:has(> div.stPlotlyChart) {
        background: rgba(255,255,255,0.82);
        border: 1px solid #E0E6EF;
        border-radius: 14px;
        padding: 8px;
    }

    .footer {
        text-align: center;
        color: #8290A4;
        font-size: 0.85rem;
        padding: 25px 0 10px 0;
    }

    hr {
        border-color: #DCE4ED;
    }
</style>
""", unsafe_allow_html=True)


# Load analytics CSV files with caching
@st.cache_data
def load_csv(folder):
    path = DATA_DIR / folder
    files = glob.glob(str(path / "part-*.csv"))

    if not files:
        return pd.DataFrame()

    return pd.read_csv(files[0])


# Configure the layout and appearance of Plotly charts
def chart_layout(fig, height=380):
    fig.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=20, r=20, t=45, b=20),
        font=dict(
            family="Arial",
            color=COLORS["navy"],
            size=12,
        ),
        paper_bgcolor="rgba(255,255,255,0)",
        plot_bgcolor="rgba(255,255,255,0)",
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1,
        ),
    )

    fig.update_xaxes(
        showgrid=True,
        gridcolor="#E9EDF3",
    )
    fig.update_yaxes(showgrid=False)

    return fig


# Format numeric and currency values
def number(value):
    return f"{value:,.0f}"


def money(value):
    return f"${value:,.2f}"


def compact_money(value):
    return f"${value / 1_000_000:.2f}M"


# Convert quality flag names into readable labels
def clean_flag_label(value):
    if pd.isna(value):
        return "Unknown"

    raw = str(value)

    if raw in FLAG_LABELS:
        return FLAG_LABELS[raw]

    parts = raw.split("|")
    labels = []

    for part in parts:
        label = FLAG_LABELS.get(
            part,
            part.replace("_", " ").title(),
        )
        labels.append(label)

    return " & ".join(labels)


# Load analytics results
daily = load_csv("daily_trips")
hourly = load_csv("hourly_trips")
revenue = load_csv("revenue_summary")
pickup = load_csv("top_pickup_zones")
dropoff = load_csv("top_dropoff_zones")
passengers = load_csv("passenger_distribution")
quality = load_csv("data_quality_summary")
quality_flags = load_csv("quality_flag_counts")
financial_quality = load_csv("financial_quality_summary")


# Build the project sidebar
with st.sidebar:
    st.markdown("## 🚕 NYC Taxi")
    st.markdown("---")

    st.markdown("### Project Overview")
    st.write("Real-Time Taxi Ride Data Analytics Pipeline")

    st.markdown("---")
    st.markdown("### Dataset")
    st.write("NYC Yellow Taxi")
    st.write("January 2024")

    st.markdown("---")
    st.markdown("### Technologies")
    st.write("• Apache Hadoop / HDFS")
    st.write("• Apache Spark")
    st.write("• Apache Kafka / Structured Streaming")
    st.write("• Streamlit")

    st.markdown("---")
    st.caption("Batch analytics dashboard | January 2024")


# Display the dashboard header
st.markdown(
    '<div class="main-title">NYC Taxi Analytics Dashboard</div>',
    unsafe_allow_html=True,
)

st.markdown(
    '<div class="subtitle">'
    'تحلیل سفرها، مناطق پرتردد، الگوی زمانی و شاخص‌های مالی تاکسی‌های نیویورک'
    '</div>',
    unsafe_allow_html=True,
)

# Validate the required analytics files
if revenue.empty or financial_quality.empty or quality.empty:
    st.error(
        "فایل‌های تحلیل پیدا نشدند. ابتدا اسکریپت Spark Analytics را اجرا کن."
    )
    st.stop()


# Extract summary records
r = revenue.iloc[0]
fq = financial_quality.iloc[0]
q = quality.iloc[0]

# Display the main performance indicators
st.markdown(
    '<div class="section-title">شاخص‌های کلیدی</div>',
    unsafe_allow_html=True,
)

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "کل سفرهای واجد شرایط",
    number(fq["eligible_trip_records"]),
)

c2.metric(
    "سفرهای معتبر مالی",
    number(fq["financial_valid_records"]),
)

c3.metric(
    "مجموع مبالغ ثبت‌شده",
    compact_money(r["total_revenue"]),
)

c4.metric(
    "میانگین مبلغ هر سفر",
    money(r["average_total_amount"]),
)

c5, c6, c7, c8 = st.columns(4)

c5.metric(
    "سفرهای کنارگذاشته‌شده مالی",
    number(fq["excluded_financial_records"]),
)

c6.metric(
    "میانگین کرایه پایه",
    money(r["average_fare_amount"]),
)

c7.metric(
    "میانگین مسافت سفر",
    f'{r["average_trip_distance"]:.2f} mi',
)

c8.metric(
    "مجموع انعام ثبت‌شده",
    compact_money(r["total_tips"]),
)

st.markdown("---")

# Display daily and hourly trip patterns
st.markdown(
    '<div class="section-title">الگوی زمانی سفرها</div>',
    unsafe_allow_html=True,
)

col1, col2 = st.columns(2)

with col1:
    if not daily.empty:
        daily["pickup_date"] = pd.to_datetime(
            daily["pickup_date"]
        )
        daily = daily.sort_values("pickup_date")

        fig = px.line(
            daily,
            x="pickup_date",
            y="trip_count",
            markers=True,
            title="Daily Trip Volume",
            color_discrete_sequence=[COLORS["steel"]],
        )

        fig.update_traces(
            line=dict(width=3),
            marker=dict(
                size=7,
                color=COLORS["teal"],
            ),
        )

        fig.update_xaxes(
            title="Date",
            range=["2024-01-01", "2024-02-01"],
            tickformat="%d %b",
            dtick=3 * 24 * 60 * 60 * 1000,
        )

        fig.update_yaxes(title="Number of Trips")

        st.plotly_chart(
            chart_layout(fig),
            use_container_width=True,
        )

        peak_day = daily.loc[daily["trip_count"].idxmax()]

        st.caption(
            f"بیشترین تعداد سفر در تاریخ "
            f"{peak_day['pickup_date'].strftime('%d %b')} "
            f"با {number(peak_day['trip_count'])} سفر ثبت شده است."
        )

with col2:
    if not hourly.empty:
        hourly["pickup_hour"] = hourly[
            "pickup_hour"
        ].astype(int)

        fig = px.bar(
            hourly.sort_values("pickup_hour"),
            x="pickup_hour",
            y="trip_count",
            title="Hourly Trip Distribution",
            color="trip_count",
            color_continuous_scale=[
                COLORS["ice"],
                COLORS["teal"],
                COLORS["navy"],
            ],
        )

        fig.update_xaxes(
            title="Hour of Day",
            dtick=1,
        )
        fig.update_yaxes(title="Number of Trips")

        st.plotly_chart(
            chart_layout(fig),
            use_container_width=True,
        )

        peak_hour = hourly.loc[hourly["trip_count"].idxmax()]

        st.caption(
            f"بیشترین حجم سفر در ساعت "
            f"{int(peak_hour['pickup_hour']):02d}:00 ثبت شده است."
        )

st.markdown("---")

# Display the busiest pickup and dropoff zones
st.markdown(
    '<div class="section-title">مناطق پرتردد</div>',
    unsafe_allow_html=True,
)

col1, col2 = st.columns(2)

with col1:
    if not pickup.empty:
        pickup_sorted = pickup.sort_values(
            "trip_count",
            ascending=True,
        )

        fig = px.bar(
            pickup_sorted,
            x="trip_count",
            y="pickup_area",
            orientation="h",
            color="Borough",
            title="Top 20 Pickup Zones",
            color_discrete_map=BOROUGH_COLORS,
            hover_data=["PULocationID", "Zone"],
        )

        fig.update_xaxes(title="Number of Trips")
        fig.update_yaxes(
            title="",
            tickfont=dict(size=10),
        )

        st.plotly_chart(
            chart_layout(fig, height=570),
            use_container_width=True,
        )

        top_pickup = pickup.sort_values(
            "trip_count",
            ascending=False,
        ).iloc[0]

        st.caption(
            f"پرترددترین منطقه سوار شدن: "
            f"{top_pickup['pickup_area']} "
            f"با {number(top_pickup['trip_count'])} سفر."
        )

with col2:
    if not dropoff.empty:
        dropoff_sorted = dropoff.sort_values(
            "trip_count",
            ascending=True,
        )

        fig = px.bar(
            dropoff_sorted,
            x="trip_count",
            y="dropoff_area",
            orientation="h",
            color="Borough",
            title="Top 20 Dropoff Zones",
            color_discrete_map=BOROUGH_COLORS,
            hover_data=["DOLocationID", "Zone"],
        )

        fig.update_xaxes(title="Number of Trips")
        fig.update_yaxes(
            title="",
            tickfont=dict(size=10),
        )

        st.plotly_chart(
            chart_layout(fig, height=570),
            use_container_width=True,
        )

        top_dropoff = dropoff.sort_values(
            "trip_count",
            ascending=False,
        ).iloc[0]

        st.caption(
            f"پرترددترین منطقه پیاده شدن: "
            f"{top_dropoff['dropoff_area']} "
            f"با {number(top_dropoff['trip_count'])} سفر."
        )

st.markdown("---")

# Display passenger count distribution
st.markdown(
    '<div class="section-title">توزیع تعداد مسافران</div>',
    unsafe_allow_html=True,
)

if not passengers.empty:
    passenger_data = passengers.copy()

    passenger_data["passenger_count"] = pd.to_numeric(
        passenger_data["passenger_count"],
        errors="coerce",
    )

    passenger_data["passenger_group"] = passenger_data[
        "passenger_count"
    ].apply(
        lambda x: (
            "Unknown"
            if pd.isna(x) or x < 0
            else (
                "3+ Passengers"
                if x >= 3
                else f"{int(x)} Passengers"
            )
        )
    )

    passenger_data = (
        passenger_data
        .groupby(
            "passenger_group",
            as_index=False,
        )["trip_count"]
        .sum()
    )

    passenger_order = [
        "0 Passengers",
        "1 Passengers",
        "2 Passengers",
        "3+ Passengers",
        "Unknown",
    ]

    passenger_data["passenger_group"] = pd.Categorical(
        passenger_data["passenger_group"],
        categories=passenger_order,
        ordered=True,
    )

    passenger_data = passenger_data.sort_values(
        "passenger_group"
    )

    fig = px.bar(
        passenger_data,
        x="passenger_group",
        y="trip_count",
        color="passenger_group",
        title="Passenger Count Distribution",
        color_discrete_sequence=PALETTE,
    )

    fig.update_xaxes(title="Passenger Count")
    fig.update_yaxes(title="Number of Trips")
    fig.update_layout(showlegend=False)

    st.plotly_chart(
        chart_layout(fig),
        use_container_width=True,
    )

    st.caption(
        "سفرهای دارای سه مسافر یا بیشتر در یک گروه نمایش داده شده‌اند."
    )

st.markdown("---")

# Display financial data quality indicators
st.markdown(
    '<div class="section-title">کیفیت داده‌های مالی</div>',
    unsafe_allow_html=True,
)

col1, col2 = st.columns(2)

with col1:
    valid_count = int(fq["financial_valid_records"])
    eligible_count = int(fq["eligible_trip_records"])

    eligibility = (
        valid_count / eligible_count * 100
        if eligible_count > 0
        else 0
    )

    st.metric(
        "اعتبار داده‌های مالی",
        f"{eligibility:.2f}%",
    )

    st.progress(eligibility / 100)

    st.caption(
        f"{number(valid_count)} سفر معتبر از "
        f"{number(eligible_count)} سفر واجد شرایط."
    )

with col2:
    reasons = {
        "Negative Fare": fq["negative_fare_records"],
        "Negative Total": fq["negative_total_records"],
        "Nonpositive Distance": fq["nonpositive_distance_records"],
        "Extreme Distance": fq["extreme_distance_records"],
        "Extreme Duration": fq["extreme_duration_records"],
        "Extreme Fare": fq["extreme_fare_records"],
        "Extreme Total": fq["extreme_total_records"],
    }

    reason_df = pd.DataFrame(
        list(reasons.items()),
        columns=["Reason", "Records"],
    ).sort_values("Records", ascending=True)

    fig = px.bar(
        reason_df,
        x="Records",
        y="Reason",
        orientation="h",
        title="Financial / Trip Quality Checks",
        color="Records",
        color_continuous_scale=[
            COLORS["ice"],
            COLORS["teal"],
            COLORS["navy"],
        ],
    )

    fig.update_xaxes(title="Number of Records")
    fig.update_yaxes(title="")

    st.plotly_chart(
        chart_layout(fig),
        use_container_width=True,
    )

# Explain overlapping quality categories
st.markdown(
    '<div class="info-note">'
    'تعداد هر نوع مشکل ممکن است با انواع دیگر هم‌پوشانی داشته باشد؛ '
    'بنابراین مقادیر نمودار دلایل را نباید با یکدیگر جمع کرد.'
    '</div>',
    unsafe_allow_html=True,
)

st.markdown("---")

# Display general data quality indicators
st.markdown(
    '<div class="section-title">کیفیت کلی داده‌ها</div>',
    unsafe_allow_html=True,
)

col1, col2 = st.columns(2)

with col1:
    total_records = int(q["total_records"])
    eligible_records = int(q["eligible_records"])

    core_eligibility = (
        eligible_records / total_records * 100
        if total_records > 0
        else 0
    )

    st.metric(
        "اعتبار داده برای تحلیل",
        f"{core_eligibility:.2f}%",
    )

    st.progress(core_eligibility / 100)

    st.caption(
        f"{number(eligible_records)} رکورد واجد شرایط از "
        f"{number(total_records)} رکورد کل."
    )

with col2:
    if not quality_flags.empty:
        flag_data = quality_flags.copy()

        flag_data["quality_flag"] = (
            flag_data["quality_flag"]
            .apply(clean_flag_label)
        )

        flag_data = flag_data.sort_values(
            "record_count",
            ascending=True,
        )

        fig = px.bar(
            flag_data,
            x="record_count",
            y="quality_flag",
            orientation="h",
            title="Data Quality Flags",
            color="record_count",
            color_continuous_scale=[
                COLORS["ice"],
                COLORS["teal"],
                COLORS["navy"],
            ],
        )

        fig.update_xaxes(title="Number of Records")
        fig.update_yaxes(title="")

        st.plotly_chart(
            chart_layout(fig, height=450),
            use_container_width=True,
        )

st.markdown("---")

# Explain the financial validation methodology
st.markdown(
    '<div class="section-title">روش‌شناسی تحلیل مالی</div>',
    unsafe_allow_html=True,
)

st.markdown("""
<div class="info-note">
برای محاسبه شاخص‌های مالی، رکوردها با محدودیت‌های زیر اعتبارسنجی شده‌اند:
<ul>
<li>Fare Amount: بین 0 تا 500 دلار</li>
<li>Total Amount: بین 0 تا 600 دلار</li>
<li>Trip Distance: بیشتر از صفر و حداکثر 100 مایل</li>
<li>Trip Duration: بیشتر از صفر و حداکثر 6 ساعت</li>
</ul>
این محدودیت‌ها برای تحلیل متعارف سفرها انتخاب شده‌اند؛
به معنی اثبات قطعی نامعتبر بودن یا تقلبی بودن هر رکورد حذف‌شده نیستند.
داده اصلی حفظ شده و فقط در محاسبات مالی از این رکوردها صرف‌نظر شده است.
</div>
""", unsafe_allow_html=True)

# Display the dashboard footer
st.markdown(
    '<div class="footer">'
    'NYC Taxi Data Engineering Project | January 2024'
    '<br>Apache Spark • Hadoop • Kafka • Streamlit'
    '</div>',
    unsafe_allow_html=True,
)
