"""把已提交的订单和库存变化格式化为企业微信通知。"""
import logging

from core.database import transaction
from integrations.wecom import send_markdown
from services.business_reports.calendar import ORDER_STORAGE


def _product_names(shop_id, items):
    """中文名为可选展示字段。按 SKU 和 ASIN 同时匹配，查询失败仍可发送原 SKU。"""
    pairs = tuple({(item['seller_sku'], item['asin']) for item in items})
    if not pairs:
        return {}
    try:
        with transaction() as cur:
            cur.execute("""SELECT seller_sku, asin, product_name FROM product_sales
                           WHERE shop_id=%s AND (seller_sku, asin) IN %s""", (shop_id,pairs))
            return {(r['seller_sku'], r['asin']): (r['product_name'] or '').strip()
                    for r in cur.fetchall()}
    except Exception as exc:
        logging.getLogger(__name__).warning('通知中文名查询失败，使用 SKU %s', type(exc).__name__)
        return {}


def on_inventory_stock_changed(shop: str, sku: str, asin: str,
                               product_name: str, old_qty: int, new_qty: int, *, shop_id):
    if not (old_qty == 0 < new_qty or new_qty == 0 < old_qty):
        return True
    cn = _product_names(shop_id, [{'seller_sku': sku, 'asin': asin}]).get((sku, asin))
    name = f"{cn}-{product_name}" if cn else product_name or sku
    title = "🟢 库存恢复" if new_qty else "🔴 库存断货"
    return send_markdown(
        f"## {title}\n"
        f"> 店铺：**{shop}**\n"
        f"> SKU：`{sku}`\n"
        f"> ASIN：`{asin}`\n"
        f"> 商品：{name}\n"
        f"> 可售库存：{old_qty} → **{new_qty}**"
    )


def on_order_new(shop, order_id, order_status, buyer_name, purchase_date, zone, lines, *, shop_id):
    # 复用本次提交的明细。待发货时已发货量通常为零，通知按订购数量展示。
    local_time = purchase_date.replace(tzinfo=ORDER_STORAGE).astimezone(zone).strftime('%Y-%m-%d %H:%M:%S %Z')
    item_count = sum(item['quantity_ordered'] for item in lines)
    names = _product_names(shop_id, lines)
    parts = []
    for item in lines:
        sku = item['seller_sku']
        cn = names.get((sku, item['asin']))
        label = f"{sku}-{cn}" if cn else sku
        parts.append(f"{label}*{item['quantity_ordered']}")
    sku_lines = ', '.join(parts)

    msg = (
        f"## \U0001f4e6 新订单\n"
        f"> 店铺：**{shop}**\n"
        f"> 订单号：`{order_id}`\n"
        f"> 状态：{order_status}\n"
        f"> 买家：{buyer_name or '-'}\n"
        f"> 时间：{local_time}\n"
        f"> 商品数：{item_count} 件"
    )
    if sku_lines:
        msg += f"\n> SKU 明细：{sku_lines}"

    return send_markdown(msg)


def on_order_cancelled(shop: str, order_id: str, buyer_name: str):
    return send_markdown(
        f"## \u274c 订单取消\n"
        f"> 店铺：**{shop}**\n"
        f"> 订单号：`{order_id}`\n"
        f"> 买家：{buyer_name or '-'}"
    )


# ==================== 库存周转通知 ====================

def on_inventory_turnover_warning(shop: str, period: str, warnings: list):
    warnings = sorted(warnings, key=lambda x: x['turnover_days'])
    lines = [f"## 库存周转预警（按现货及各商品策略）\n"]
    lines.append(f"> 店铺：**{shop}**  |  日期: {period}  |  预警SKU: {len(warnings)} 个\n")
    for w in warnings:
        lines.append(
            f"- **{w['sku']}** - {w['product_name']}"
            f"  : 周转 **{w['turnover_days']}** 天"
            f"  | 近7天销量: {w['sales_7d']}"
            f"  | 当前库存: {w['current_stock']}"
            f"  | 入库中: {w.get('inbound_qty', 0)}"
            f"  | 含计划数量: {w.get('total_available', w['current_stock'])}"
        )
    content = "\n".join(lines)
    return send_markdown(content)
