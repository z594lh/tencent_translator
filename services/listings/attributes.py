"""属性补丁、语言规范化和类型结构解析。"""



def _simplify_field_schema(name, defn, defs):
    """
    将单个字段的 JSON Schema 定义精简为前端可用格式。
    递归跟踪 items.$ref 链提取 enum / maxLength / type。
    """
    if not isinstance(defn, dict):
        return None

    info = {
        "name": name,
        "label": defn.get('title', name),
        "description": defn.get('description', ''),
    }

    # 递归提取深层 value schema
    value_schema = _extract_value_schema(defn, defs)

    json_type = value_schema.get('type', defn.get('type', 'string'))
    if 'enum' in value_schema:
        info['enum'] = value_schema['enum']
        info['enum_names'] = value_schema.get('enumNames', value_schema['enum'])
    if 'maxLength' in value_schema:
        info['max_length'] = value_schema['maxLength']
    if 'examples' in value_schema or 'examples' in defn:
        info['examples'] = value_schema.get('examples') or defn.get('examples')

    # 映射前端控件类型
    if any(kw in name for kw in ('media_locator', 'image_locator')):
        info['type'] = 'image'
    elif any(kw in name for kw in ('dimensions', 'length_width_height')):
        info['type'] = 'dimensions'
    elif 'weight' in name:
        info['type'] = 'weight'
    elif 'price' in name:
        info['type'] = 'price'
    elif 'enum' in info:
        info['type'] = 'select'
    elif json_type in ('boolean',):
        info['type'] = 'boolean'
    elif name.startswith(('is_', 'has_')) or 'batteries' in name:
        info['type'] = 'boolean'
    elif json_type in ('integer', 'number'):
        info['type'] = json_type
    else:
        info['type'] = 'string'

    return info


def _extract_value_schema(defn, defs):
    """
    递归跟踪 items.$ref 链，直到找到 value 属性定义。
    处理两级 ref: field → items:$ref → properties.value
    """
    items = defn.get('items', {})
    if not isinstance(items, dict):
        return {}

    # 情况1：items 直接有 properties.value
    iprops = items.get('properties', {})
    if 'value' in iprops and isinstance(iprops['value'], dict):
        return iprops['value']

    # 情况2：items.$ref → 定义 → properties.value
    iref = items.get('$ref', '')
    if iref.startswith('#/$defs/'):
        ref_def = defs.get(iref.split('#/$defs/')[1], {})
        rprops = ref_def.get('properties', {})
        if 'value' in rprops and isinstance(rprops['value'], dict):
            return rprops['value']

    # 情况3：items.properties.value 本身有 enum
    if 'value' in iprops:
        return iprops['value'] if isinstance(iprops['value'], dict) else {}

    return {}


def _build_sync_patches(source_attrs, target_attrs, fields):
    """根据源属性、目标属性和要同步的字段，构建 JSON Patch 操作列表"""
    patches = []
    bullet_indices = []
    other_fields = []

    for f in fields:
        f = str(f).strip()
        if f.startswith('bullet_point_'):
            try:
                idx = int(f.split('_')[-1]) - 1
                bullet_indices.append(idx)
            except (ValueError, IndexError):
                pass
        else:
            other_fields.append(f)

    for field_name in other_fields:
        src_val = source_attrs.get(field_name)
        if src_val:
            patches.append({
                "op": "replace",
                "path": f"/attributes/{field_name}",
                "value": deep_copy_attrs(src_val)
            })

    if bullet_indices:
        src_bullets = source_attrs.get('bullet_point', [])
        if not isinstance(src_bullets, list):
            src_bullets = []
        tgt_bullets = target_attrs.get('bullet_point', [])
        if not isinstance(tgt_bullets, list):
            tgt_bullets = []

        new_bullets = list(tgt_bullets)
        for idx in bullet_indices:
            if idx < 0 or idx >= len(src_bullets):
                continue
            bullet = deep_copy_attrs(src_bullets[idx])
            if idx < len(new_bullets):
                new_bullets[idx] = bullet
            else:
                while len(new_bullets) < idx:
                    new_bullets.append({})
                new_bullets.append(bullet)

        patches.append({
            "op": "replace",
            "path": "/attributes/bullet_point",
            "value": new_bullets
        })

    return patches


def deep_copy_attrs(val):
    """深拷贝属性值（避免引用泄漏）"""
    if isinstance(val, dict):
        return {k: deep_copy_attrs(v) for k, v in val.items()}
    elif isinstance(val, list):
        return [deep_copy_attrs(v) for v in val]
    return val


def _extract_first_lang_value(attr_list):
    """从属性数组中提取第一个带 language_tag 的 value"""
    if not attr_list or not isinstance(attr_list, list):
        return None
    for item in attr_list:
        if isinstance(item, dict) and 'value' in item:
            return item['value']
    return None


def _extract_first_plain_value(attr_list):
    """从属性数组中提取第一个纯 value（不带 language_tag）"""
    if not attr_list or not isinstance(attr_list, list):
        return None
    for item in attr_list:
        if isinstance(item, dict) and 'value' in item:
            return item['value']
    return None


def _extract_first_media_location(attr_list):
    """提取图片 locator 中的 media_location"""
    if not attr_list or not isinstance(attr_list, list):
        return None
    for item in attr_list:
        if isinstance(item, dict) and item.get('media_location'):
            return item['media_location']
    return None


def _update_language_tags(obj, language_tag):
    """递归更新 JSON 对象中所有的 language_tag 字段（用于深层嵌套）"""
    count = 0
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key == 'language_tag' and isinstance(value, str) and value != language_tag:
                obj[key] = language_tag
                count += 1
            else:
                count += _update_language_tags(value, language_tag)
    elif isinstance(obj, list):
        for item in obj:
            count += _update_language_tags(item, language_tag)
    return count


def _normalize_attributes_language(attributes, language_tag):
    """
    规范化 attributes 中所有条目的 language_tag：
    - 若某属性数组中已有目标语言条目，删除其他语言条目
    - 若没有目标语言条目，切换所有语言条目的 tag
    - 同时递归更新深层嵌套的 language_tag
    """
    count = 0
    if not isinstance(attributes, dict):
        return count

    for key, value in list(attributes.items()):
        if isinstance(value, list) and len(value) > 0:
            target_entries = []
            other_lang_entries = []
            no_tag_entries = []

            for item in value:
                if isinstance(item, dict) and 'language_tag' in item:
                    if item['language_tag'] == language_tag:
                        target_entries.append(item)
                    else:
                        other_lang_entries.append(item)
                else:
                    no_tag_entries.append(item)
                    count += _update_language_tags(item, language_tag)

            if target_entries and other_lang_entries:
                attributes[key] = target_entries + no_tag_entries
                count += len(other_lang_entries)
            elif not target_entries and other_lang_entries:
                for item in other_lang_entries:
                    item['language_tag'] = language_tag
                    count += 1
                    count += _update_language_tags(item, language_tag)

        elif isinstance(value, list):
            for item in value:
                count += _update_language_tags(item, language_tag)
        elif isinstance(value, dict):
            count += _normalize_attributes_language(value, language_tag)

    return count
