"""模型无关的工具目录。后端只允许已经登记并在本任务开启的能力。"""
from copy import deepcopy
from ..core.codec import digest
from services.listing_performance.common import DomainError


def freeze(rows, allow_plan):
    tools = [
        {'type': 'function', 'function': {
            'name': row['name'], 'description': row['description'],
            'parameters': deepcopy(row['parameters']),
        }}
        for row in rows if row['enabled'] and (allow_plan or not row['required'])
    ]
    return {'tools': tools, 'hash': digest(tools), 'names': [t['function']['name'] for t in tools]}


def discussion(menu, product_ids, target_description):
    """任务私有菜单只开放已授权商品，多商品必须明确选择目标。"""
    tools = menu['tools']
    if not product_ids:
        tools = [t for t in tools if t['function']['name'] == 'read_chat_history']
    elif len(product_ids) > 1:
        for tool in tools:
            if tool['function']['name'] == 'read_chat_history':
                continue
            params = tool['function']['parameters']
            params.setdefault('properties', {})['product_id'] = {
                'type': 'string', 'enum': sorted(product_ids), 'description': target_description,
            }
            params.setdefault('required', []).append('product_id')
    menu.update(tools=tools, names=[t['function']['name'] for t in tools], hash=digest(tools))


def validate(menu, name, arguments, text):
    if name not in menu['names']:
        raise DomainError(text('registry.not_enabled'), 422)
    if not isinstance(arguments, dict):
        raise DomainError(text('registry.invalid_arguments'), 422)
