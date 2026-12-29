"""内部记账收支与报销状态。"""
import os
from decimal import Decimal
from core.database import get_db_connection
from services.accounting.entries import log_transaction_action
from services.accounting.attachments import save_base64_image
from services.accounting.categories import VALID_TRANSACTION_TYPES


# ============================================================
# 工具: 字段差异对比
# ============================================================
def _diff_fields(old_data, new_data):
    diff_old = {}
    diff_new = {}
    for k, v in new_data.items():
        old_v = old_data.get(k)
        if isinstance(old_v, (int, float, Decimal)) or isinstance(v, (int, float, Decimal)):
            try:
                if float(old_v) != float(v):
                    diff_old[k] = old_v
                    diff_new[k] = v
            except (ValueError, TypeError):
                if str(old_v) != str(v):
                    diff_old[k] = old_v
                    diff_new[k] = v
        elif str(old_v) != str(v):
            diff_old[k] = old_v
            diff_new[k] = v
    return diff_old, diff_new


# ============================================================
# 工具: 分类校验
# ============================================================
def _validate_category(conn, category_code, transaction_type):
    """校验分类编码是否属于当前 transaction_type 或 all"""
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT id FROM transaction_categories WHERE code = %s AND is_active = 1 AND type IN (%s, 'all')",
                (category_code, transaction_type)
            )
            return cursor.fetchone() is not None
    except Exception:
        return True  # 分类表可能尚未创建，兼容处理


# ============================================================
# 辅助: 构建筛选条件
# ============================================================
def _build_filter_conditions(start_date, end_date, category, account_type, reimbursed, created_by, source_no, transaction_type=None):
    conditions = []
    params = []

    if transaction_type:
        types = [t.strip() for t in transaction_type.split(',') if t.strip() in VALID_TRANSACTION_TYPES]
        if types:
            placeholders = ','.join(['%s'] * len(types))
            conditions.append(f"t.transaction_type IN ({placeholders})")
            params.extend(types)

    if start_date:
        conditions.append("t.date >= %s")
        params.append(start_date)
    if end_date:
        conditions.append("t.date <= %s")
        params.append(end_date)
    if category:
        conditions.append("t.category = %s")
        params.append(category)
    if account_type:
        conditions.append("t.account_type = %s")
        params.append(account_type)
    if reimbursed:
        val = reimbursed.lower()
        if val == 'false':
            conditions.append("t.reimbursed = %s")
            params.append(0)
        elif val == 'true':
            conditions.append("t.reimbursed = %s")
            params.append(1)
        elif val in ('0', '1'):
            conditions.append("t.reimbursed = %s")
            params.append(int(val))
    if created_by:
        conditions.append("t.created_by = %s")
        params.append(int(created_by))
    if source_no:
        conditions.append("t.source_no LIKE %s")
        params.append(f"%{source_no}%")

    where_clause = " AND ".join(conditions) if conditions else "1=1"
    return where_clause, tuple(params)


# ============================================================
# 路由: 交易列表（分页 + 筛选）
# ============================================================
def get_transaction_list(query_args):
    """
    获取交易列表
    查询参数: transaction_type, start_date, end_date, category, account_type, reimbursed, created_by, source_no, page, page_size
    """
    try:
        start_date = query_args.get('start_date', '').strip()
        end_date = query_args.get('end_date', '').strip()
        category = query_args.get('category', '').strip()
        account_type = query_args.get('account_type', '').strip()
        reimbursed = query_args.get('reimbursed', '').strip()
        created_by = query_args.get('created_by', '').strip()
        source_no = query_args.get('source_no', '').strip()
        transaction_type = query_args.get('transaction_type', '').strip()
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 100:
            page_size = 20

        conn = get_db_connection()
        try:
            where_clause, where_params = _build_filter_conditions(
                start_date, end_date, category, account_type, reimbursed, created_by, source_no, transaction_type
            )

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) as total FROM transactions t WHERE {where_clause}", where_params)
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                list_sql = f"""
                    SELECT
                        t.id, t.transaction_type, t.date, t.category, t.source_type, t.source_no, t.amount, t.remark,
                        t.has_invoice, t.invoice_image, t.account_type, t.reimbursed,
                        t.created_at, t.updated_at,
                        t.created_by, COALESCE(cu.nickname, '系统') as created_by_name,
                        t.updated_by, COALESCE(uu.nickname, '系统') as updated_by_name
                    FROM transactions t
                    LEFT JOIN users cu ON t.created_by = cu.id
                    LEFT JOIN users uu ON t.updated_by = uu.id
                    WHERE {where_clause}
                    ORDER BY t.date DESC, t.created_at DESC
                    LIMIT %s OFFSET %s
                """
                cursor.execute(list_sql, where_params + (page_size, offset))
                rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {"list": rows, "total": total, "page": page, "page_size": page_size}
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 获取列表异常: {e}")
        return ({"status": "error", "message": f"获取失败: {e}"}), 500


# ============================================================
# 路由: 新增交易记录
# ============================================================
def create_transaction(read_json, actor):
    """
    新增交易记录
    请求参数: {transaction_type, date, category, amount, remark, has_invoice, invoice_image, account_type, reimbursed}
    """
    try:
        user_id = actor['id']
        data = read_json()
        if not data:
            return ({"status": "error", "message": "请求数据不能为空"}), 400

        transaction_type = data.get('transaction_type', 'expense').strip()
        date = data.get('date', '').strip()
        category = data.get('category', '').strip()
        amount = data.get('amount')
        remark = data.get('remark', '').strip()
        has_invoice = 1 if data.get('has_invoice') else 0
        invoice_image = data.get('invoice_image', '').strip()
        account_type = data.get('account_type', '').strip()
        reimbursed = 1 if data.get('reimbursed') else 0

        if transaction_type not in VALID_TRANSACTION_TYPES:
            return ({"status": "error", "message": f"交易类型无效，仅支持: {', '.join(VALID_TRANSACTION_TYPES)}"}), 400
        if not date:
            return ({"status": "error", "message": "日期不能为空"}), 400
        if not category:
            return ({"status": "error", "message": "分类不能为空"}), 400
        if amount is None:
            return ({"status": "error", "message": "金额不能为空"}), 400
        try:
            amount = float(amount)
        except (ValueError, TypeError):
            return ({"status": "error", "message": "金额格式错误"}), 400

        if transaction_type in ('expense', 'income'):
            if amount < 0:
                return ({"status": "error", "message": "支出/收入金额不能为负数"}), 400
        elif transaction_type == 'adjustment':
            if amount == 0:
                return ({"status": "error", "message": "盘盈冲正金额不能为0"}), 400

        if not account_type:
            return ({"status": "error", "message": "账户类型不能为空"}), 400

        if account_type == 'company' and reimbursed:
            return ({"status": "error", "message": "公账记录不支持报销"}), 400

        if invoice_image:
            invoice_image = save_base64_image(invoice_image)

        conn = get_db_connection()
        try:
            if not _validate_category(conn, category, transaction_type):
                return ({"status": "error", "message": f"分类 '{category}' 不适用于 {transaction_type} 类型"}), 400

            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO transactions
                    (transaction_type, user_id, date, category, amount, remark, has_invoice, invoice_image, account_type, reimbursed, created_by, updated_by)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (transaction_type, user_id, date, category, amount, remark, has_invoice, invoice_image, account_type, reimbursed, user_id, user_id))
                new_id = cursor.lastrowid

                log_transaction_action(
                    conn, new_id, 'CREATE', user_id,
                    old_data=None,
                    new_data={'transaction_type': transaction_type, 'date': date, 'category': category,
                              'amount': amount, 'remark': remark, 'has_invoice': has_invoice,
                              'invoice_image': invoice_image, 'account_type': account_type,
                              'reimbursed': reimbursed}
                )
                conn.commit()

                return ({"status": "success", "message": "新增成功", "data": {"id": new_id}}), 201
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 新增异常: {e}")
        return ({"status": "error", "message": f"新增失败: {e}"}), 500


# ============================================================
# 路由: 编辑交易记录
# ============================================================
def update_transaction(read_json, actor, id):
    """
    更新交易记录（支持部分更新）
    请求参数: {transaction_type, date, category, amount, remark, has_invoice, invoice_image, account_type, reimbursed}
    """
    try:
        user_id = actor['id']
        data = read_json()
        if not data:
            return ({"status": "error", "message": "请求数据不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, transaction_type, date, category, amount, remark, has_invoice,
                           invoice_image, account_type, reimbursed
                    FROM transactions WHERE id = %s
                """, (id,))
                old_row = cursor.fetchone()
                if not old_row:
                    return ({"status": "error", "message": "记录不存在"}), 404

                update_fields = []
                params = []
                changed_data = {}

                if 'date' in data:
                    update_fields.append("date = %s")
                    params.append(data['date'])
                    changed_data['date'] = data['date']
                if 'category' in data:
                    update_fields.append("category = %s")
                    params.append(data['category'])
                    changed_data['category'] = data['category']
                if 'amount' in data:
                    try:
                        amt = float(data['amount'])
                    except (ValueError, TypeError):
                        return ({"status": "error", "message": "金额格式错误"}), 400

                    ttype = data.get('transaction_type', old_row['transaction_type'])
                    if ttype in ('expense', 'income'):
                        if amt < 0:
                            return ({"status": "error", "message": "支出/收入金额不能为负数"}), 400
                    elif ttype == 'adjustment':
                        if amt == 0:
                            return ({"status": "error", "message": "盘盈冲正金额不能为0"}), 400

                    update_fields.append("amount = %s")
                    params.append(amt)
                    changed_data['amount'] = amt
                if 'remark' in data:
                    update_fields.append("remark = %s")
                    params.append(data['remark'])
                    changed_data['remark'] = data['remark']
                if 'has_invoice' in data:
                    val = 1 if data['has_invoice'] else 0
                    update_fields.append("has_invoice = %s")
                    params.append(val)
                    changed_data['has_invoice'] = val
                if 'invoice_image' in data:
                    invoice_image_val = save_base64_image(data['invoice_image'])
                    update_fields.append("invoice_image = %s")
                    params.append(invoice_image_val)
                    changed_data['invoice_image'] = invoice_image_val
                if 'account_type' in data:
                    update_fields.append("account_type = %s")
                    params.append(data['account_type'])
                    changed_data['account_type'] = data['account_type']
                if 'reimbursed' in data:
                    val = 1 if data['reimbursed'] else 0
                    update_fields.append("reimbursed = %s")
                    params.append(val)
                    changed_data['reimbursed'] = val

                if not update_fields:
                    return ({"status": "error", "message": "没有需要更新的字段"}), 400

                # 校验 account_type + reimbursed
                ttype = data.get('transaction_type', old_row['transaction_type'])
                atype = data.get('account_type', old_row['account_type'])
                rmb = changed_data.get('reimbursed', old_row.get('reimbursed', 0))
                if atype == 'company' and rmb:
                    return ({"status": "error", "message": "公账记录不支持报销"}), 400

                # 校验分类
                new_cat = data.get('category', old_row['category'])
                if 'category' in data and not _validate_category(conn, new_cat, ttype):
                    return ({"status": "error", "message": f"分类 '{new_cat}' 不适用于 {ttype} 类型"}), 400
                if 'transaction_type' in data and not _validate_category(conn, new_cat, ttype):
                    return ({"status": "error", "message": f"分类 '{new_cat}' 不适用于 {ttype} 类型"}), 400

                update_fields.append("updated_by = %s")
                params.append(user_id)
                params.append(id)

                sql = f"UPDATE transactions SET {', '.join(update_fields)} WHERE id = %s"
                cursor.execute(sql, tuple(params))

                diff_old, diff_new = _diff_fields(old_row, changed_data)
                log_transaction_action(conn, id, 'UPDATE', user_id, old_data=diff_old, new_data=diff_new)
                conn.commit()

                return ({"status": "success", "message": "更新成功"})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 更新异常: {e}")
        return ({"status": "error", "message": f"更新失败: {e}"}), 500


# ============================================================
# 路由: 切换报销状态
# ============================================================
def toggle_reimburse_status(actor, id):
    """切换报销状态（仅 transaction_type=expense 且 account_type=personal 的记录有效）"""
    try:
        user_id = actor['id']

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT id, transaction_type, account_type, reimbursed FROM transactions WHERE id = %s",
                    (id,)
                )
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "记录不存在"}), 404

                if row['transaction_type'] != 'expense':
                    return ({"status": "error", "message": "仅支出记录支持报销"}), 400
                if row['account_type'] != 'personal':
                    return ({"status": "error", "message": "仅私账支出支持报销"}), 400

                new_status = 0 if row['reimbursed'] else 1
                cursor.execute(
                    "UPDATE transactions SET reimbursed = %s, updated_by = %s WHERE id = %s",
                    (new_status, user_id, id)
                )

                log_transaction_action(
                    conn, id, 'UPDATE', user_id,
                    old_data={'reimbursed': row['reimbursed']},
                    new_data={'reimbursed': new_status}
                )
                conn.commit()

                return ({"status": "success", "message": "状态切换成功", "data": {"reimbursed": new_status}})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 切换报销状态异常: {e}")
        return ({"status": "error", "message": f"切换失败: {e}"}), 500


# ============================================================
# 路由: 删除交易记录
# ============================================================
def delete_transaction(actor, id):
    """删除交易记录（同时删除关联发票文件）"""
    try:
        user_id = actor['id']

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """SELECT id, transaction_type, date, category, amount, remark, has_invoice,
                              invoice_image, account_type, reimbursed
                       FROM transactions WHERE id = %s""",
                    (id,)
                )
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "记录不存在"}), 404

                cursor.execute("DELETE FROM transactions WHERE id = %s", (id,))

                log_transaction_action(conn, id, 'DELETE', user_id, old_data=row, new_data=None)
                conn.commit()

                invoice_image = row.get('invoice_image', '')
                if invoice_image and invoice_image.startswith('/static/'):
                    local_path = invoice_image.lstrip('/')
                    if os.path.exists(local_path):
                        try:
                            os.remove(local_path)
                        except Exception as file_err:
                            print(f"[Transactions] 删除发票文件失败: {file_err}")

                return ({"status": "success", "message": "删除成功"})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 删除异常: {e}")
        return ({"status": "error", "message": f"删除失败: {e}"}), 500


# ============================================================
# 路由: 操作日志
# ============================================================
def get_transaction_logs(id):
    """获取某笔交易记录的操作日志"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT
                        l.id, l.transaction_id, l.action, l.user_id,
                        COALESCE(u.nickname, '系统') as operator_name,
                        l.old_data, l.new_data, l.created_at
                    FROM transaction_logs l
                    LEFT JOIN users u ON l.user_id = u.id
                    WHERE l.transaction_id = %s
                    ORDER BY l.created_at DESC
                """, (id,))
                rows = cursor.fetchall()

                return ({"status": "success", "data": rows})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 查询日志异常: {e}")
        return ({"status": "error", "message": f"查询失败: {e}"}), 500


# ============================================================
# 路由: 统计汇总
# ============================================================
def get_transaction_summary(query_args):
    """
    交易统计汇总，支持与列表相同的筛选条件。
    查询参数: transaction_type, start_date, end_date, category, account_type, reimbursed, created_by, source_no
    返回:
      total_count, net_amount,
      by_type      [{transaction_type, amount, count}]
      by_category  [{transaction_type, category, amount, count}]
    """
    try:
        start_date = query_args.get('start_date', '').strip()
        end_date = query_args.get('end_date', '').strip()
        category = query_args.get('category', '').strip()
        account_type = query_args.get('account_type', '').strip()
        reimbursed = query_args.get('reimbursed', '').strip()
        created_by = query_args.get('created_by', '').strip()
        source_no = query_args.get('source_no', '').strip()
        transaction_type = query_args.get('transaction_type', '').strip()

        conn = get_db_connection()
        try:
            where_clause, where_params = _build_filter_conditions(
                start_date, end_date, category, account_type, reimbursed, created_by, source_no, transaction_type
            )

            with conn.cursor() as cursor:
                # 总计（净值: 收入 - 支出 + 调整）
                cursor.execute(f"""
                    SELECT
                        COUNT(*) as total_count,
                        COALESCE(SUM(CASE
                            WHEN t.transaction_type = 'income' THEN t.amount
                            WHEN t.transaction_type = 'expense' THEN -t.amount
                            ELSE t.amount
                        END), 0) as net_amount
                    FROM transactions t WHERE {where_clause}
                """, where_params)
                totals = cursor.fetchone()

                # 按类型分组
                cursor.execute(f"""
                    SELECT t.transaction_type,
                           COALESCE(SUM(t.amount), 0) as amount,
                           COUNT(*) as count
                    FROM transactions t
                    WHERE {where_clause}
                    GROUP BY t.transaction_type
                    ORDER BY t.transaction_type
                """, where_params)
                by_type = cursor.fetchall()

                # 按分类分组（带 transaction_type）
                cursor.execute(f"""
                    SELECT t.transaction_type, t.category,
                           COALESCE(SUM(t.amount), 0) as amount,
                           COUNT(*) as count
                    FROM transactions t
                    WHERE {where_clause}
                    GROUP BY t.transaction_type, t.category
                    ORDER BY t.transaction_type, amount DESC
                """, where_params)
                by_category = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "total_count": totals['total_count'],
                        "net_amount": float(totals['net_amount']) if totals['net_amount'] is not None else 0,
                        "by_type": by_type,
                        "by_category": by_category,
                    }
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 统计汇总异常: {e}")
        return ({"status": "error", "message": f"查询失败: {e}"}), 500
