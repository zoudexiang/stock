from datetime import datetime

import time
import pandas as pd
import mplfinance as mpf
import matplotlib.pyplot as plt
import warnings
from io import BytesIO
import base64
from sqlalchemy import create_engine, text
from concurrent.futures import ThreadPoolExecutor

from src.utils import constants

# ====================== 【只改这里】MySQL 配置 ======================
MYSQL_HOST = constants.db_config['host']
MYSQL_USER = constants.db_config['user']
MYSQL_PASSWORD = constants.db_config['password']
MYSQL_DB = constants.db_config['database']
# ===================================================================

# -------------------- 屏蔽警告 + 加速配置 --------------------
warnings.filterwarnings("ignore")
plt.set_loglevel("error")
plt.rcParams['figure.max_open_warning'] = 0
plt.rcParams['font.sans-serif'] = ['Microsoft YaHei']
plt.rcParams['axes.unicode_minus'] = False

# 数据库引擎
engine = create_engine(
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}/{MYSQL_DB}?charset=utf8mb4"
)


# -------------------- A股风格：涨红跌绿 --------------------
mc = mpf.make_marketcolors(
    up='r',
    down='g',
    edge='inherit',
    wick='inherit',
    volume='inherit'
)
s_style = mpf.make_mpf_style(marketcolors=mc, gridstyle='')


# -------------------- 极快绘图 --------------------
def fast_plot(df):
    try:
        fig, ax = mpf.plot(
            df, type="candle", volume=True, style=s_style,
            figratio=(10, 5), figscale=0.7,
            returnfig=True
        )
        buf = BytesIO()
        fig.savefig(buf, format="png", bbox_inches="tight", dpi=80)
        buf.seek(0)
        img = base64.b64encode(buf.read()).decode()
        plt.close(fig)
        return f"data:image/png;base64,{img}"
    except:
        return ""


def process_one(code, df_k_all):
    df = df_k_all[df_k_all["code"] == code].copy()
    if len(df) < 5:
        return code, ""
    df.set_index("dt", inplace=True)
    return code, fast_plot(df)


# ======================================================================================
# ✅ 长下影阳线：收盘价 > 开盘价，且下影线占整根 K 线 30% 以上
# SQL 逻辑保持原样，不做任何修改
# ======================================================================================
SELECT_SQL = """
select
    code,
    stock_name,
    dt,
    price_open,
    price_highest,
    price_lowest,
    price_close,
    -- 下影线长度
    round(price_open - price_lowest, 4) as lower_shadow,
    -- 整根k线长度
    round(price_highest - price_lowest, 4) as total_range,
    -- 下影线占整根k线比例
    round((price_open - price_lowest) / (price_highest - price_lowest), 4) as lower_shadow_ratio
from stock_detail
where dt = CURDATE()    
  and price_close > price_open
  and price_highest > price_lowest
  and code not like '688%%' 
  and upper(stock_name) not like '%%ST%%'
  and (price_open - price_lowest) / (price_highest - price_lowest) >= 0.30
order by lower_shadow_ratio desc;
"""


def generate_lower_shadow_html():
    print("📥 加载长下影阳线股票数据...")

    # 1. 执行原始选股 SQL
    df = pd.read_sql(text(SELECT_SQL), engine)

    if df.empty:
        print("❌ 暂无符合条件的长下影阳线股票")
        return

    df["code"] = df["code"].astype(str).str.strip()
    df["dt"] = pd.to_datetime(df["dt"])

    # 2. 关联行业信息
    sql_industry = """
        SELECT
            code,
            industry,
            industry_detail
        FROM dim_stock_tag
    """
    df_industry = pd.read_sql(text(sql_industry), engine)

    # 兼容 SH600000、SZ000001、600000、000001 等格式
    df_industry["code_clean"] = (
        df_industry["code"]
        .astype(str)
        .str.upper()
        .str.replace(r"^(SH|SZ)", "", regex=True)
        .str.strip()
    )

    df = df.merge(
        df_industry[["code_clean", "industry", "industry_detail"]],
        left_on="code",
        right_on="code_clean",
        how="left"
    )

    df["industry"] = df["industry"].fillna("未分类")
    df["industry_detail"] = df["industry_detail"].fillna("")

    # 板块内部继续按照原始 SQL 排序：下影线占比从高到低
    df = df.sort_values(
        "lower_shadow_ratio",
        ascending=False
    ).reset_index(drop=True)

    # 3. 获取最新交易日的涨幅、周期涨幅和收盘价
    codes = df["code"].unique().tolist()
    ph = ",".join([f"'{c}'" for c in codes])

    sql_latest = f"""
        SELECT
            code,
            dt,
            price_close,
            rise,
            rise_5,
            rise_10,
            rise_15
        FROM stock_detail
        WHERE code IN ({ph})
        ORDER BY dt DESC
    """

    df_latest = pd.read_sql(text(sql_latest), engine)
    df_latest["code"] = df_latest["code"].astype(str).str.strip()

    # 同一股票可能存在多条历史数据，只取最新一条
    df_latest = df_latest.sort_values("dt", ascending=False).drop_duplicates("code")

    df = df.merge(
        df_latest[
            [
                "code",
                "price_close",
                "rise",
                "rise_5",
                "rise_10",
                "rise_15"
            ]
        ],
        on="code",
        how="left",
        suffixes=("", "_latest")
    )

    # 优先使用行情表中的最新收盘价；若为空，则使用选股 SQL 的收盘价
    df["price_close"] = df["price_close_latest"].fillna(df["price_close"])
    df["rise"] = df["rise"].fillna(0)

    # 4. 加载这些股票的 K 线
    k_sql = f"""
        SELECT dt, code,
               price_open AS Open, price_close AS Close,
               price_highest AS High, price_lowest AS Low,
               trade_amount AS Volume, rise
        FROM stock_detail
        WHERE code IN ({ph})
        ORDER BY code, dt
    """

    df_k = pd.read_sql(k_sql, engine)
    df_k["dt"] = pd.to_datetime(df_k["dt"])

    # 保留最近 3 个月 K 线
    end_dt = df_k["dt"].max()
    start_dt = end_dt - pd.DateOffset(months=3)
    df_k = df_k[df_k["dt"] >= start_dt].copy()

    # 平盘 K 线处理
    df_k.loc[df_k["Close"] == df_k["Open"], "Close"] += 0.0001

    # 最新价和涨幅映射
    last_df = df_k.sort_values("dt").groupby("code").last()[["Close", "rise"]]
    price_map = last_df["Close"].round(2).to_dict()
    rise_map = last_df["rise"].round(2).to_dict()

    # 5. 多线程绘图
    print("🖼️ 开始绘制K线...")
    img_map = {}

    def plot_one(code):
        d = df_k[df_k["code"] == code].copy()
        if len(d) < 5:
            return code, ""
        d.set_index("dt", inplace=True)
        return code, fast_plot(d)

    with ThreadPoolExecutor(max_workers=6) as executor:
        res = list(executor.map(plot_one, codes))

    for c, i in res:
        img_map[c] = i

    # 6. 按行业分组，行业按股票数量从多到少排序
    ind_cnt = df["industry"].value_counts().sort_values(ascending=False)
    industries = ind_cnt.index.tolist()

    # 7. 生成 HTML，沿用原页面结构、样式、Tab、列切换和 K 线展示方式
    print("🌍 生成HTML...")
    html = '''
    <!DOCTYPE html>
    <html lang="zh-CN">
    <head>
        <meta charset="UTF-8">
        <title>长下影阳线选股</title>
        <style>
            *{box-sizing:border-box;margin:0;padding:0;font-family:Microsoft YaHei}
            body{background:#f5f7fa;padding:20px}
            .container{max-width:1900px;margin:0 auto}
            .title{text-align:center;margin-bottom:20px}
            .col-switch{display:flex;gap:8px;justify-content:center;margin-bottom:20px}
            .col-btn{padding:10px 20px;border:none;border-radius:6px;background:#e3e6ed;cursor:pointer}
            .col-btn.active{background:#2f80ed;color:white}
            .tab-wrap{background:white;padding:15px;border-radius:10px;margin-bottom:20px}
            .tabs{display:flex;gap:8px;flex-wrap:wrap}
            .tab{padding:8px 16px;background:#f1f3f5;border:0;border-radius:6px;cursor:pointer}
            .tab.active{background:#2f80ed;color:white}
            .tab-content{display:none;grid-template-columns:repeat(3,1fr);gap:16px}
            .tab-content.active{display:grid}
            .card{background:white;padding:12px;border-radius:12px}
            .card img{width:100%;border-radius:8px;margin-top:10px}
            .stock-title{font-weight:bold}
            .price{color:#e63946;font-size:14px;margin-left:6px}
            .rise-green{color:#28a745;font-size:14px;margin-left:4px}
            .rise-red{color:#e63946;font-size:14px;margin-left:4px}
            .sub{font-size:12px;color:#888;margin-top:4px}
            .rule-wrap{
                text-align:center;
                margin-bottom:16px;
                font-size:16px;
                font-weight:bold;
                line-height:1.7;
                animation: colorLoop 4s infinite linear;
            }
            @keyframes colorLoop {
                0%{color:#ff2222;}
                25%{color:#00aa22;}
                50%{color:#ddbb00;}
                75%{color:#9922bb;}
                100%{color:#ff2222;}
            }
        </style>
    </head>
    <body>
        <div class="container">
            <div class="rule-wrap">
                个人选股核心原则：<br/>
                1、异动<br/>
                2、市值<br/>
                3、板块内低位<br/>
                4、一轮主升浪后清洗2天的
            </div>
            <h1 class="title">📈 长下影阳线选股 K 线看板</h1>
            <div class="col-switch">
                <button class="col-btn" onclick="changeColumns(2)">2列</button>
                <button class="col-btn active" onclick="changeColumns(3)">3列</button>
                <button class="col-btn" onclick="changeColumns(4)">4列</button>
                <button class="col-btn" onclick="changeColumns(5)">5列</button>
            </div>
            <div class="tab-wrap">
                <div class="tabs">
    '''

    # 行业 Tab
    for i, ind in enumerate(industries):
        active = "active" if i == 0 else ""
        html += (
            f'<button class="tab {active}" onclick="setTab({i})">'
            f'{ind}({ind_cnt[ind]})</button>'
        )

    html += '</div></div>'

    # 行业卡片
    for i, ind in enumerate(industries):
        active = "active" if i == 0 else ""
        html += f'<div class="tab-content {active}">'

        sub_df = df[df["industry"] == ind]

        for _, r in sub_df.iterrows():
            code = r["code"]
            img = img_map.get(code, "")

            if not img:
                continue

            price = price_map.get(code, "")
            rise_val = rise_map.get(code, 0)

            lower_shadow_ratio = float(r["lower_shadow_ratio"])
            lower_shadow = float(r["lower_shadow"])
            total_range = float(r["total_range"])

            price_str = f"({price}元)" if price else ""
            rise_cls = "rise-red" if rise_val >= 0 else "rise-green"
            rise_str = (
                f'<span class="{rise_cls}">{rise_val:+.2f}%</span>'
            )

            # 周期涨幅：沿用原页面红色显示
            rise_5 = r["rise_5"]
            rise_10 = r["rise_10"]
            rise_15 = r["rise_15"]

            rise_5_text = f"{rise_5:.2f}%" if pd.notna(rise_5) else "--"
            rise_10_text = f"{rise_10:.2f}%" if pd.notna(rise_10) else "--"
            rise_15_text = f"{rise_15:.2f}%" if pd.notna(rise_15) else "--"

            html += f'''
            <div class="card">
                <div class="stock-title">
                    {code} {r["stock_name"]}
                    <span class="price">{price_str}</span>
                    {rise_str}
                </div>
                <div class="sub" style="color:red; font-weight:bold;">
                    下影线占比: {lower_shadow_ratio * 100:.2f}%
                    ｜ 下影线: {lower_shadow:.4f}
                    ｜ 全长: {total_range:.4f}
                </div>
                <div class="sub" style="color:red; font-weight:bold;">
                    5日涨幅: {rise_5_text}
                    ｜ 10日涨幅: {rise_10_text}
                    ｜ 15日涨幅: {rise_15_text}
                </div>
                <div class="sub">{r["industry_detail"]}</div>
                <img src="{img}">
            </div>
            '''

        html += "</div>"

    html += '''
        <script>
            function changeColumns(col) {
                let grids = document.querySelectorAll('.tab-content');
                grids.forEach(g => {
                    g.style.gridTemplateColumns = `repeat(${col}, 1fr)`;
                });
                document.querySelectorAll('.col-btn').forEach((btn, i) => {
                    btn.classList.toggle('active', parseInt(btn.innerText[0]) === col);
                });
            }

            function setTab(i) {
                document.querySelectorAll('.tab-content').forEach((e, j) => {
                    e.classList.toggle('active', j == i);
                    document.querySelectorAll('.tab')[j].classList.toggle('active', j == i);
                });
            }
        </script>
    </body></html>
    '''

    filename = (
        f"../html/{datetime.now().strftime('%Y-%m-%d')}"
        f"_长下影阳线选股.html"
    )

    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"✅ 完成！文件已生成：{filename}")


if __name__ == "__main__":
    start_time = time.time()

    generate_lower_shadow_html()

    end_time = time.time()
    cost_time = end_time - start_time

    print(f"程序总耗时：{cost_time:.2f} 秒")
