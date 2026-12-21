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

engine = create_engine(
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}/{MYSQL_DB}?charset=utf8mb4"
)

# -------------------- A股风格：涨红跌绿 --------------------
mc = mpf.make_marketcolors(
    up='r', down='g', edge='inherit', wick='inherit', volume='inherit'
)
s_style = mpf.make_mpf_style(marketcolors=mc, gridstyle='')

# -------------------- 极快绘图 --------------------
def fast_plot(df):
    try:
        fig, ax = mpf.plot(
            df, type="candle", volume=True, style=s_style,
            figratio=(10, 5), figscale=0.7, returnfig=True
        )
        buf = BytesIO()
        fig.savefig(buf, format="png", bbox_inches="tight", dpi=80)
        buf.seek(0)
        img = base64.b64encode(buf.read()).decode()
        plt.close(fig)
        return f"data:image/png;base64,{img}"
    except Exception:
        return ""

# ======================================================================================
def generate_low_osc_html(lower_begin_times, lower_end_times, high_times):

    print("📥 加载低震荡选股数据...")

    old_sql_filter = f"""
    select
        a.code,
        b.stock_name,
        b.price_close,
        b.min_price_mult as price_lowest_close_times,
        b.max_price_mult as price_highest_close_times
    from (
        select
            code
        from (
            select
                code,
                count(1) as num
            from (
                select
                    dt, code, rise
                from (
                    select
                        dt, 
                        code, 
                        rise,
                        row_number() over(partition by code order by dt desc) as s
                    from stock_detail
                    where dt>=date_sub(curdate(), interval 10 day)
                        and code not like '688%%' 
                        and upper(stock_name) not like '%%ST%%' 
                ) t
                where s<=2
            ) t
            where rise>=-3.5 and rise<=3.5
            group by code
        ) t
        where num=2
    ) a join (
        select
            code, 
            stock_name, 
            price_close, 
            min_price_mult, 
            max_price_mult
        from (
            select
                a.code, 
                a.stock_name, 
                a.price_close,
                -- 最近 30 个自然日 最低价格相较于今日最低价
                round(b.price_min / a.price_lowest, 2) as min_price_mult,
                -- 最近 30 个自然日 最高价格相较于今日最低价
                round(b.price_max / a.price_lowest, 2) as max_price_mult
            from (
                select 
                    code, 
                    stock_name, 
                    price_close,
                    price_lowest
                from stock_detail
                where dt=curdate()
            ) a join (
                -- 最近 30个自然日 最低、最高价格
                select 
                    code, 
                    min(price_lowest) as price_min, 
                    max(price_highest) as price_max
                from stock_detail
                where dt>=date_sub(curdate(), interval 30 day)
                group by code
            ) b on a.code=b.code
        ) t
        where min_price_mult >= {lower_begin_times}
          and min_price_mult <= {lower_end_times}
          and max_price_mult >= {high_times}
    ) b on a.code=b.code
    order by max_price_mult desc;
    """

    # 去除掉规则 1 后的 sql 逻辑
    sql_filter = f'''
    select
        code, 
        stock_name, 
        price_close, 
        min_price_mult as price_lowest_close_times,
        max_price_mult as price_highest_close_times
    from (
        select
            a.code, 
            a.stock_name, 
            a.price_close,
            -- 最近 30 个自然日 最低价格相较于今日最低价
            round(b.price_min / a.price_lowest, 2) as min_price_mult,
            -- 最近 30 个自然日 最高价格相较于今日最低价
            round(b.price_max / a.price_lowest, 2) as max_price_mult
        from (
            select 
                code, 
                stock_name, 
                price_close,
                price_lowest
            from stock_detail
            where dt=curdate()
            -- where dt='2026-12-18'
                and code not like '688%%' 
                and upper(stock_name) not like '%%ST%%'
        ) a join (
            -- 最近 30个自然日 最低、最高价格
            select 
                code, 
                min(price_lowest) as price_min, 
                max(price_highest) as price_max
            from stock_detail
            where dt>=date_sub('2026-12-18', interval 30 day)
            group by code
        ) b on a.code=b.code
    ) t
    where min_price_mult >= {lower_begin_times}
      and min_price_mult <= {lower_end_times}
      and max_price_mult >= {high_times}
    order by max_price_mult desc;
    '''

    df = pd.read_sql(text(sql_filter), engine)
    if df.empty:
        print("❌ 暂无符合条件的个股")
        return
    print(f"✅ 筛选出符合条件股票数量：{len(df)}")

    sql_tag = "SELECT code, industry, industry_detail FROM dim_stock_tag"
    df_tag = pd.read_sql(text(sql_tag), engine)
    df_tag["code_clean"] = df_tag["code"].str.upper().str.replace(r'^(SH|SZ)', '', regex=True).str.strip()
    df["code"] = df["code"].astype(str).str.strip()

    df_merge = pd.merge(
        df,
        df_tag[["code_clean","industry","industry_detail"]],
        left_on="code", right_on="code_clean", how="left"
    )

    print("====行业分布统计====")
    print(df_merge['industry'].value_counts())
    print("====前10条数据====")
    print(df_merge[['code','industry','industry_detail']].head(10))

    df_merge["industry"] = df_merge["industry"].fillna("未分类")
    df_merge["industry_detail"] = df_merge["industry_detail"].fillna("无细分板块")
    df_merge = df_merge.sort_values(["industry", "price_highest_close_times"], ascending=[True, False])

    codes = df_merge["code"].unique().tolist()
    ph = ",".join([f"'{c}'" for c in codes])
    k_sql = f"""
        SELECT dt, code,
               price_open AS Open, price_close AS Close,
               price_highest AS High, price_lowest AS Low,
               trade_amount AS Volume, rise
        FROM stock_detail
        WHERE code IN ({ph})
        ORDER BY code, dt
    """
    df_k = pd.read_sql(text(k_sql), engine)
    df_k["dt"] = pd.to_datetime(df_k["dt"])
    end_dt = df_k["dt"].max()
    start_dt = end_dt - pd.DateOffset(months=3)
    df_k = df_k[df_k["dt"] >= start_dt].copy()
    df_k.loc[df_k["Close"] == df_k["Open"], "Close"] += 0.0001

    last_df = df_k.sort_values("dt").groupby("code").last()[["Close", "rise"]]
    rise_map = last_df["rise"].round(2).to_dict()

    print("🖼️ 开始批量绘制K线图...")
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

    ind_cnt = df_merge["industry"].value_counts().sort_values(ascending=False)
    industries = ind_cnt.index.tolist()
    print(f"✅ 一共生成TAB板块数量：{len(industries)}")

    rule_text = (
        f"选股规则：<br/>"
        f"1.最近连续2个交易日涨跌幅绝对值都在3%以内（废弃）<br/>"
        f"2.近30自然日最低价/今日最低价 {lower_begin_times}~{lower_end_times}倍<br/>"
        f"3.近30自然日最高价 ≥ 今日最低价{high_times}倍<br/>"
        f"板块内排序：最高价相对今日最低价倍数越大，越靠前"
    )

    print("🌍 生成选股HTML页面...")
    html = '''
    <!DOCTYPE html>
    <html lang="zh-CN">
    <head>
        <meta charset="UTF-8">
        <title>近期窄幅震荡，30日高点≥今日最低价 K 线看板</title>
        <style>
            *{box-sizing:border-box;margin:0;padding:0;font-family:Microsoft YaHei}
            body{background:#f5f7fa;padding:20px}
            .container{max-width:1900px;margin:0 auto}
            .title{text-align:center;margin-bottom:20px}
            .col-switch{display:flex;gap:8px;justify-content:center;margin-bottom:20px;align-items:center}
            .col-btn{padding:10px 20px;border:none;border-radius:6px;background:#e3e6ed;cursor:pointer}
            .col-btn.active{background:#2f80ed;color:white}
            .col-btn.up-only.active{background:#e63946;color:white}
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
            .ratio-text{color:red;font-weight:bold;margin-top:4px;margin-bottom:4px}
            .rule-wrap{text-align:center;margin-bottom:16px;font-size:16px;font-weight:bold;line-height:1.7;animation: colorLoop 4s infinite linear;}
            @keyframes colorLoop {
                0%{color:#ff2222;} 25%{color:#00aa22;} 50%{color:#ddbb00;}
                75%{color:#9922bb;} 100%{color:#ff2222;}
            }
        </style>
    </head>
    <body>
        <div class="container">
            <div class="rule-wrap">''' + rule_text + '''</div>
            <h1 class="title">📊 窄幅震荡蓄势个股 K 线看板</h1>
            <div class="col-switch">
                <button class="col-btn" onclick="changeColumns(2)">2列</button>
                <button class="col-btn active" onclick="changeColumns(3)">3列</button>
                <button class="col-btn" onclick="changeColumns(4)">4列</button>
                <button class="col-btn" onclick="changeColumns(5)">5列</button>
                <button id="upOnlyBtn" class="col-btn up-only" onclick="toggleUpOnly()">仅显示今日上涨</button>
            </div>
            <div class="tab-wrap">
                <div class="tabs">
    '''

    for i, ind in enumerate(industries):
        active = "active" if i == 0 else ""
        # 新增：data-name 保存行业名，刷新数量时不丢名字
        html += f'<button class="tab {active}" data-name="{ind}" onclick="setTab({i})">{ind}({ind_cnt[ind]})</button>'
    html += '</div></div>'

    for i, ind in enumerate(industries):
        active = "active" if i == 0 else ""
        html += f'<div class="tab-content {active}" data-index="{i}">'
        sub_df = df_merge[df_merge["industry"] == ind]
        for _, r in sub_df.iterrows():
            code = r["code"]
            img = img_map.get(code, "")
            if not img:
                continue
            price_close = round(r["price_close"],2)
            rise_val = rise_map.get(code, 0)
            highest_times = r["price_highest_close_times"]
            lowest_times = r["price_lowest_close_times"]
            rise_cls = "rise-red" if rise_val >= 0 else "rise-green"
            rise_str = f'<span class="{rise_cls}">{rise_val:+.2f}%</span>'
            html += f'''
            <div class="card" data-rise="{rise_val}">
                <div class="stock-title">{code} {r["stock_name"]}<span class="price">{price_close}元</span>{rise_str}</div>
                <div class="ratio-text">最高价{highest_times}倍最新价，最低价{lowest_times}倍最新价</div>
                <div class="sub">{r["industry_detail"]}</div>
                <img src="{img}">
            </div>
            '''
        html += "</div>" 

    html += '''
        <script>
            let upOnly = false;

            function applyFilter() {
                const contents = document.querySelectorAll('.tab-content');
                contents.forEach((content, i) => {
                    let visible = 0;
                    content.querySelectorAll('.card').forEach(card => {
                        const rise = parseFloat(card.getAttribute('data-rise')) || 0;
                        const show = (!upOnly || rise > 0);
                        card.style.display = show ? '' : 'none';
                        if (show) visible++;
                    });
                    // 同步刷新对应 Tab 按钮上的数量
                    const tabBtn = document.querySelectorAll('.tab')[i];
                    if (tabBtn) tabBtn.innerText = `${tabBtn.dataset.name}(${visible})`;
                });
            }

            function toggleUpOnly() {
                upOnly = !upOnly;
                const btn = document.getElementById('upOnlyBtn');
                btn.classList.toggle('active', upOnly);
                btn.innerText = upOnly ? '显示全部' : '仅显示今日上涨';
                applyFilter();
            }

            function changeColumns(col) {
                let grids = document.querySelectorAll('.tab-content');
                grids.forEach(g => {
                    g.style.gridTemplateColumns = `repeat(${col}, 1fr)`;
                });
                document.querySelectorAll('.col-btn').forEach((btn,i) => {
                    btn.classList.toggle('active', parseInt(btn.innerText[0]) === col);
                });
            }

            function setTab(i){
                document.querySelectorAll('.tab-content').forEach((e,j)=>{
                    e.classList.toggle('active',j==i)
                    document.querySelectorAll('.tab')[j].classList.toggle('active',j==i)
                });
            }
        </script>
    </body></html>
    '''

    filename = f"../html/{datetime.now().strftime('%Y-%m-%d')}_窄幅区间震荡蓄势股票.html"
    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"✅ 选股HTML生成完成！文件路径：{filename}")

if __name__ == "__main__":
    start_time = time.time()
    # 底部：今日最低价要求在近 30 个自然日内 [0.9 ~ 1.25] 倍最低价范围内
    lower_begin_times=0.9
    lower_end_times=1.25
    # 顶部：今日最低价要求在近 30 个自然日内 [1.15 ~ +∞) 倍最高价
    high_times=1.15
    generate_low_osc_html(lower_begin_times, lower_end_times, high_times)
    end_time = time.time()
    print(f"程序总耗时：{end_time - start_time:.2f} 秒")
