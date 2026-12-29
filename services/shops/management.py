"""店铺设置、校验及默认店铺权限。"""
from services.shops.repository import binding_candidates, get_all_active_shops
from core.database import get_db_connection
from services.permissions.catalog import has_permission


VALID_REGIONS = {'na', 'eu', 'fe'}


def _validate_shop_data(data: dict, is_update: bool = False) -> dict:
    """校验并提取店铺数据，返回 (errors, cleaned_data)"""
    errors = {}
    cleaned = {}

    shop_name = data.get('shop_name', '').strip()
    if not shop_name:
        errors['shop_name'] = '店铺名称不能为空'
    elif len(shop_name) > 100:
        errors['shop_name'] = '店铺名称不能超过100个字符'
    cleaned['shop_name'] = shop_name

    seller_id = data.get('seller_id', '').strip()
    if not seller_id:
        errors['seller_id'] = 'Seller ID 不能为空'
    elif len(seller_id) > 50:
        errors['seller_id'] = 'Seller ID 不能超过50个字符'
    cleaned['seller_id'] = seller_id

    sp_refresh_token = (data.get('sp_refresh_token') or data.get('refresh_token') or '').strip()
    if not sp_refresh_token and not is_update:
        errors['sp_refresh_token'] = 'SP-API Refresh Token 不能为空'
    cleaned['sp_refresh_token'] = sp_refresh_token

    group = data.get('credential_group_id')
    cleaned['credential_group_id'] = None
    if group not in (None, ''):
        if not str(group).isascii() or not str(group).isdecimal() or len(str(group)) > 10 or int(group) < 1:
            errors['credential_group_id'] = '凭证组 ID 必须是正整数'
        else:
            cleaned['credential_group_id'] = int(group)

    cleaned['ads_refresh_token'] = (data.get('ads_refresh_token') or '').strip() or None

    ads_profile_id = (data.get('ads_profile_id') or '').strip()
    if ads_profile_id and len(ads_profile_id) > 32:
        errors['ads_profile_id'] = 'ads_profile_id 不能超过32个字符'
    cleaned['ads_profile_id'] = ads_profile_id or None

    marketplace_id = data.get('marketplace_id', '').strip()
    if not marketplace_id:
        errors['marketplace_id'] = 'Marketplace ID 不能为空'
    elif len(marketplace_id) > 20:
        errors['marketplace_id'] = 'Marketplace ID 不能超过20个字符'
    cleaned['marketplace_id'] = marketplace_id

    region = data.get('region', 'na').strip().lower()
    if region not in VALID_REGIONS:
        errors['region'] = f'Region 必须是 na/eu/fe 之一'
    cleaned['region'] = region

    status = data.get('status')
    if status is not None:
        try:
            cleaned['status'] = 1 if int(status) else 0
        except (ValueError, TypeError):
            errors['status'] = 'status 必须是 0 或 1'
    else:
        cleaned['status'] = 1

    is_default = data.get('is_default')
    if is_default is not None:
        try:
            cleaned['is_default'] = 1 if int(is_default) else 0
        except (ValueError, TypeError):
            errors['is_default'] = 'is_default 必须是 0 或 1'
    else:
        cleaned['is_default'] = 0

    return errors, cleaned


def list_shops():
    """
    查询所有启用的店铺列表（用于前端下拉选择器）
    """
    try:
        shops = get_all_active_shops()
        # 只返回前端需要的字段
        data = [
            {
                "id": shop["id"],
                "shop_name": shop["shop_name"],
                "seller_id": shop["seller_id"],
                "marketplace_id": shop["marketplace_id"],
                "region": shop["region"],
                "is_default": shop["is_default"],
            }
            for shop in shops
        ]
        return ({
            "status": "success",
            "data": data
        })
    except Exception as e:
        print(f"[Shops] 查询店铺列表异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def list_all_shops():
    """
    查询所有店铺（含禁用），用于管理后台
    """
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, credential_group_id, shop_name, seller_id,
                           marketplace_id, region,
                           status, is_default, created_at, updated_at
                    FROM amazon_shops
                    ORDER BY id
                """)
                rows = cursor.fetchall()
                return ({
                    "status": "success",
                    "data": rows
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 查询所有店铺异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_shop(shop_id):
    """
    只返回授权状态，编辑时未提交新凭证则保留原值。
    """
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, credential_group_id, shop_name, seller_id,
                           (COALESCE(ads_refresh_token, '') <> '') AS ads_authorized, ads_profile_id,
                           marketplace_id, region, status, is_default,
                           created_at, updated_at
                    FROM amazon_shops
                    WHERE id = %s
                    LIMIT 1
                """, (shop_id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "店铺不存在"}), 404
                return ({"status": "success", "data": row})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 查询店铺详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_shop(read_json, actor):
    """
    创建新店铺
    """
    try:
        data = read_json() or {}
        errors, cleaned = _validate_shop_data(data)
        if cleaned['is_default'] and not has_permission(actor['id'], 'shops:set_default'):
            return dict(status='error', message='无权设置默认店铺'), 403
        if errors:
            return ({"status": "error", "message": "参数校验失败", "errors": errors}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                groups = binding_candidates(cursor, cleaned['credential_group_id'])
                if not groups:
                    return dict(status='error', message='未找到启用的凭证组'), 400
                if len(groups) != 1:
                    return dict(status='error', message='存在多个启用的凭证组，请指定凭证组 ID'), 400
                cleaned['credential_group_id'] = groups[0]

                # 检查 seller_id + marketplace_id 是否已存在
                cursor.execute("""
                    SELECT id FROM amazon_shops
                    WHERE seller_id = %s AND marketplace_id = %s
                    LIMIT 1
                """, (cleaned['seller_id'], cleaned['marketplace_id']))
                if cursor.fetchone():
                    return ({
                        "status": "error",
                        "message": "该 Seller ID 与 Marketplace ID 组合已存在"
                    }), 409

                cursor.execute("""
                    INSERT INTO amazon_shops
                    (credential_group_id, shop_name, seller_id, sp_refresh_token,
                     ads_refresh_token, ads_profile_id, marketplace_id, region, status, is_default)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    cleaned['credential_group_id'],
                    cleaned['shop_name'],
                    cleaned['seller_id'],
                    cleaned['sp_refresh_token'],
                    cleaned['ads_refresh_token'],
                    cleaned['ads_profile_id'],
                    cleaned['marketplace_id'],
                    cleaned['region'],
                    cleaned['status'],
                    cleaned['is_default'],
                ))
                new_id = cursor.lastrowid

                # 如果设为默认，取消其他店铺的默认状态
                if cleaned['is_default']:
                    cursor.execute("""
                        UPDATE amazon_shops SET is_default = 0 WHERE id != %s
                    """, (new_id,))

                conn.commit()
                return ({
                    "status": "success",
                    "message": "创建成功",
                    "data": {"id": new_id}
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 创建店铺异常: {type(e).__name__}")
        return dict(status='error', message='创建店铺失败，请检查店铺配置'), 500


def update_shop(read_json, actor, shop_id):
    """
    更新店铺信息
    """
    try:
        data = read_json() or {}
        errors, cleaned = _validate_shop_data(data, is_update=True)
        if errors:
            return ({"status": "error", "message": "参数校验失败", "errors": errors}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                # 检查店铺是否存在
                cursor.execute("""SELECT id,is_default,credential_group_id,
                                  (COALESCE(ads_refresh_token,'') <> '' OR COALESCE(ads_profile_id,'') <> '') AS has_ads
                                  FROM amazon_shops WHERE id = %s FOR UPDATE""", (shop_id,))
                existing = cursor.fetchone()
                if not existing:
                    return ({"status": "error", "message": "店铺不存在"}), 404
                if 'is_default' not in data:
                    cleaned['is_default'] = existing['is_default']
                if existing['is_default'] != cleaned['is_default'] and not has_permission(
                        actor['id'], 'shops:set_default'):
                    return dict(status='error', message='无权更改默认店铺'), 403

                group = cleaned['credential_group_id']
                if group is not None and group != existing['credential_group_id']:
                    if not binding_candidates(cursor, group):
                        return dict(status='error', message='未找到启用的凭证组'), 400
                    if not cleaned['sp_refresh_token']:
                        return dict(status='error', message='更换凭证组时请提供新组的 SP 授权'), 400
                    # 防止将旧应用的广告授权带到另一组，也不静默清空现有授权。
                    if existing['has_ads'] and not (cleaned['ads_refresh_token'] and cleaned['ads_profile_id']):
                        return dict(status='error', message='更换凭证组时请同时提供新组的广告授权和广告账户'), 400

                # 检查 seller_id + marketplace_id 是否与其他店铺冲突
                cursor.execute("""
                    SELECT id FROM amazon_shops
                    WHERE seller_id = %s AND marketplace_id = %s AND id != %s
                    LIMIT 1
                """, (cleaned['seller_id'], cleaned['marketplace_id'], shop_id))
                if cursor.fetchone():
                    return ({
                        "status": "error",
                        "message": "该 Seller ID 与 Marketplace ID 组合已被其他店铺使用"
                    }), 409

                cursor.execute("""
                    UPDATE amazon_shops SET
                        credential_group_id = COALESCE(%s, credential_group_id),
                        shop_name = %s,
                        seller_id = %s,
                        sp_refresh_token = COALESCE(%s, sp_refresh_token),
                        ads_refresh_token = COALESCE(%s, ads_refresh_token),
                        ads_profile_id = COALESCE(%s, ads_profile_id),
                        marketplace_id = %s,
                        region = %s,
                        status = COALESCE(%s, status),
                        is_default = %s
                    WHERE id = %s
                """, (
                    group,
                    cleaned['shop_name'],
                    cleaned['seller_id'],
                    cleaned['sp_refresh_token'] or None,
                    cleaned['ads_refresh_token'],
                    cleaned['ads_profile_id'],
                    cleaned['marketplace_id'],
                    cleaned['region'],
                    cleaned['status'] if 'status' in data else None,
                    cleaned['is_default'],
                    shop_id,
                ))

                # 如果设为默认，取消其他店铺的默认状态
                if cleaned['is_default'] and not existing['is_default']:
                    cursor.execute("""
                        UPDATE amazon_shops SET is_default = 0 WHERE id != %s
                    """, (shop_id,))

                conn.commit()
                return ({"status": "success", "message": "更新成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 更新店铺异常: {type(e).__name__}")
        return dict(status='error', message='更新店铺失败，请检查店铺配置'), 500


def delete_shop(shop_id):
    """
    删除店铺（软删除：将 status 设为 0）
    禁止删除默认店铺
    """
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, is_default, shop_name FROM amazon_shops WHERE id = %s LIMIT 1
                """, (shop_id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "店铺不存在"}), 404

                if row['is_default']:
                    return ({
                        "status": "error",
                        "message": "默认店铺不能删除，请先设置其他店铺为默认"
                    }), 400

                cursor.execute("""
                    UPDATE amazon_shops SET status = 0, is_default = 0 WHERE id = %s
                """, (shop_id,))
                conn.commit()
                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 删除店铺异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def set_default_shop(shop_id):
    """
    设置默认店铺
    """
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, status FROM amazon_shops WHERE id = %s LIMIT 1
                """, (shop_id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "店铺不存在"}), 404

                if not row['status']:
                    return ({"status": "error", "message": "禁用的店铺不能设为默认"}), 400

                cursor.execute("""
                    UPDATE amazon_shops SET is_default = 0 WHERE id != %s
                """, (shop_id,))
                cursor.execute("""
                    UPDATE amazon_shops SET is_default = 1 WHERE id = %s
                """, (shop_id,))
                conn.commit()
                return ({"status": "success", "message": "设置默认店铺成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Shops] 设置默认店铺异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
