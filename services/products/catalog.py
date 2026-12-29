"""商品信息、查询和维护。"""
import json
import threading
from core.database import get_db_connection
from services.products.media import _save_product_image, _delete_image_file


NEW_FIELDS = [
    'material_cn', 'material_en',
    'purpose', 'brand', 'model',
    'declare_value', 'currency',
    'hs_code', 'is_electric', 'is_magnetic',
    'amazon_internal_id', 'asin', 'fnsku',
    'vat_number', 'eori_number',
    'sales_url', 'weight_kg', 'dimensions_cm',
    'image_url', 'image_urls', 'category_id'
]


def _build_field_select(base_fields=None):
    """构建查询字段列表"""
    if base_fields is None:
        base_fields = [
            'id', 'seller_sku', 'product_name', 'declare_name_cn', 'declare_name_en',
            'remark', 'status', 'created_at', 'updated_at'
        ]
    return ', '.join(base_fields + NEW_FIELDS)


def _extract_product_data(data):
    """从请求数据中提取新增字段值（兼容 dict / werkzeug MultiDict）"""
    def _val(key, default=None, strip=False):
        v = data.get(key, default)
        if v is None:
            return default
        if strip and isinstance(v, str):
            v = v.strip() or None
        return v

    return {
        'material_cn': _val('material_cn', '', True),
        'material_en': _val('material_en', '', True),
        'purpose': _val('purpose', '', True),
        'brand': _val('brand', '', True),
        'model': _val('model', '', True),
        'declare_value': _val('declare_value') or None,
        'currency': _val('currency', 'USD', True),
        'hs_code': _val('hs_code', '', True),
        'is_electric': int(_val('is_electric', 0) or 0),
        'is_magnetic': int(_val('is_magnetic', 0) or 0),
        'amazon_internal_id': _val('amazon_internal_id', '', True),
        'asin': _val('asin', '', True),
        'fnsku': _val('fnsku', '', True),
        'vat_number': _val('vat_number', '', True),
        'eori_number': _val('eori_number', '', True),
        'sales_url': _val('sales_url', '', True),
        'weight_kg': _val('weight_kg') or None,
        'dimensions_cm': _val('dimensions_cm', '', True),
        'image_url': _val('image_url', '', True),
        'image_urls': _val('image_urls', '', True),
        'category_id': int(_val('category_id') or 0) or None,
    }


# ==================== CRUD 接口 ====================
def list_products(query_args):
    """查询产品列表（支持分页、关键字搜索）"""
    try:
        keyword = query_args.get('keyword', '').strip() or None
        status = query_args.get('status', '').strip() or None
        category_id = query_args.get('category_id', '').strip() or None
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                conditions = ["1=1"]
                params = []

                if keyword:
                    conditions.append(
                        "(seller_sku LIKE %s OR product_name LIKE %s OR declare_name_cn LIKE %s OR brand LIKE %s OR asin LIKE %s)"
                    )
                    like_val = f"%{keyword}%"
                    params.extend([like_val, like_val, like_val, like_val, like_val])

                if status is not None:
                    conditions.append("status = %s")
                    params.append(int(status))

                if category_id is not None:
                    conditions.append("category_id = %s")
                    params.append(int(category_id))

                where_clause = " AND ".join(conditions)

                # 统计总数
                cursor.execute(f"SELECT COUNT(*) as total FROM products WHERE {where_clause}", tuple(params))
                total = cursor.fetchone()['total']

                # 分页查询
                offset = (page - 1) * page_size
                sql = f"""
                    SELECT {_build_field_select()}
                    FROM products
                    WHERE {where_clause}
                    ORDER BY id DESC
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, tuple(params + [page_size, offset]))
                rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "list": rows,
                        "total": total,
                        "page": page,
                        "page_size": page_size
                    }
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Products] 查询异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_product(product_id):
    """查询单个产品详情"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT {_build_field_select()}
                    FROM products WHERE id = %s
                """, (product_id,))
                row = cursor.fetchone()

                if not row:
                    return ({"status": "error", "message": "产品不存在"}), 404

                return ({"status": "success", "data": row})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Products] 查询详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_product(read_json, multipart, form_data, uploads):
    """创建产品（支持 multipart/form-data 图片上传）"""
    try:
        data = form_data if multipart else (read_json() or {})

        seller_sku = data.get('seller_sku', '').strip()
        product_name = data.get('product_name', '').strip()

        if not seller_sku:
            return ({"status": "error", "message": "Seller SKU 不能为空"}), 400
        if not product_name:
            return ({"status": "error", "message": "产品名称不能为空"}), 400

        extra = _extract_product_data(data)

        # multipart 模式下处理文件上传
        if multipart:
            main_image = uploads.get('main_image')
            if main_image and main_image.filename:
                extra['image_url'] = _save_product_image(main_image)

            images = uploads.getlist('images')
            uploaded_urls = []
            for img in images:
                if img and img.filename:
                    url = _save_product_image(img)
                    if url:
                        uploaded_urls.append(url)
            if uploaded_urls:
                extra['image_urls'] = json.dumps(uploaded_urls, ensure_ascii=False)

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                # 检查 seller_sku 是否已存在
                cursor.execute("SELECT id FROM products WHERE seller_sku = %s", (seller_sku,))
                if cursor.fetchone():
                    return ({"status": "error", "message": "Seller SKU 已存在"}), 400

                columns = [
                    'seller_sku', 'product_name', 'declare_name_cn', 'declare_name_en',
                    'remark', 'status'
                ] + NEW_FIELDS
                placeholders = ', '.join(['%s'] * len(columns))
                sql = f"""
                    INSERT INTO products ({', '.join(columns)})
                    VALUES ({placeholders})
                """
                cursor.execute(sql, (
                    seller_sku,
                    product_name,
                    data.get('declare_name_cn', '').strip() or None,
                    data.get('declare_name_en', '').strip() or None,
                    data.get('remark', '').strip() or None,
                    data.get('status', 1),
                    *[extra[f] for f in NEW_FIELDS]
                ))
                conn.commit()
                new_id = cursor.lastrowid

                return ({"status": "success", "message": "创建成功", "data": {"id": new_id}})
        finally:
            conn.close()

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Products] 创建异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def update_product(read_json, multipart, form_data, uploads, product_id):
    """更新产品（支持 multipart/form-data 图片上传替换）"""
    try:
        data = form_data if multipart else (read_json() or {})

        seller_sku = data.get('seller_sku', '').strip()
        product_name = data.get('product_name', '').strip()

        if not seller_sku:
            return ({"status": "error", "message": "Seller SKU 不能为空"}), 400
        if not product_name:
            return ({"status": "error", "message": "产品名称不能为空"}), 400

        extra = _extract_product_data(data)
        deleted_urls = []

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                # 查询旧数据（含图片信息）
                cursor.execute(f"""
                    SELECT {_build_field_select()}
                    FROM products WHERE id = %s
                """, (product_id,))
                old_product = cursor.fetchone()

                if not old_product:
                    return ({"status": "error", "message": "产品不存在"}), 404

                # 检查 seller_sku 是否被其他产品占用
                cursor.execute(
                    "SELECT id FROM products WHERE seller_sku = %s AND id != %s",
                    (seller_sku, product_id)
                )
                if cursor.fetchone():
                    return ({"status": "error", "message": "Seller SKU 已存在"}), 400

                # 解析旧多图列表
                old_image_url = old_product.get('image_url')
                old_image_urls_str = old_product.get('image_urls') or '[]'
                try:
                    old_image_urls = json.loads(old_image_urls_str) if old_image_urls_str else []
                except Exception:
                    old_image_urls = []

                # multipart 模式下处理文件上传和保留逻辑
                if multipart:
                    # 主图处理
                    main_image = uploads.get('main_image')
                    if main_image and main_image.filename:
                        extra['image_url'] = _save_product_image(main_image)
                        if old_image_url and old_image_url != extra['image_url']:
                            deleted_urls.append(old_image_url)
                    elif 'existing_image_url' in data:
                        # 前端显式指定保留/删除主图
                        extra['image_url'] = data.get('existing_image_url', '').strip() or None
                        if old_image_url and old_image_url != extra['image_url']:
                            deleted_urls.append(old_image_url)
                    else:
                        # 未传文件也未指定 existing，保留原值
                        if old_image_url:
                            extra['image_url'] = old_image_url

                    # 多图处理
                    images = uploads.getlist('images')
                    uploaded_urls = []
                    for img in images:
                        if img and img.filename:
                            url = _save_product_image(img)
                            if url:
                                uploaded_urls.append(url)

                    # 保留的已有图片
                    if 'existing_image_urls' in data:
                        existing_str = data.get('existing_image_urls', '[]').strip()
                        try:
                            existing_urls = json.loads(existing_str) if existing_str else []
                        except Exception:
                            existing_urls = []
                    else:
                        existing_urls = old_image_urls

                    # 合并：保留的旧图 + 新上传（去重保序）
                    merged = list(dict.fromkeys(existing_urls + uploaded_urls))
                    extra['image_urls'] = json.dumps(merged, ensure_ascii=False) if merged else None

                    # 找出被删除的旧图
                    for old_url in old_image_urls:
                        if old_url not in merged:
                            deleted_urls.append(old_url)
                else:
                    # JSON 模式下：如果前端传了 image_url / image_urls 直接用；
                    # 如果没传（None），则保留原值
                    if extra.get('image_url') is None and old_image_url:
                        extra['image_url'] = old_image_url
                    new_urls_str = extra.get('image_urls')
                    if new_urls_str:
                        try:
                            new_urls = json.loads(new_urls_str) if new_urls_str else []
                        except Exception:
                            new_urls = []
                        for old_url in old_image_urls:
                            if old_url not in new_urls:
                                deleted_urls.append(old_url)
                    else:
                        # 没传 image_urls，保留原值
                        if old_image_urls:
                            extra['image_urls'] = old_image_urls_str

                set_clause = ', '.join([
                    'seller_sku=%s', 'product_name=%s', 'declare_name_cn=%s',
                    'declare_name_en=%s', 'remark=%s', 'status=%s'
                ] + [f"{f}=%s" for f in NEW_FIELDS])
                sql = f"""
                    UPDATE products
                    SET {set_clause}
                    WHERE id = %s
                """
                cursor.execute(sql, (
                    seller_sku,
                    product_name,
                    data.get('declare_name_cn', '').strip() or None,
                    data.get('declare_name_en', '').strip() or None,
                    data.get('remark', '').strip() or None,
                    data.get('status', 1),
                    *[extra[f] for f in NEW_FIELDS],
                    product_id
                ))
                conn.commit()

                # 异步清理被删除的旧图
                if deleted_urls:
                    threading.Thread(
                        target=lambda urls: [_delete_image_file(u) for u in urls],
                        args=(deleted_urls,),
                        daemon=True
                    ).start()

                return ({"status": "success", "message": "更新成功"})
        finally:
            conn.close()

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Products] 更新异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_product(product_id):
    """删除产品"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM products WHERE id = %s", (product_id,))
                conn.commit()

                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "产品不存在"}), 404

                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Products] 删除异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
