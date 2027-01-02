"""商品申报使用独立模型场景，无会话、工具和平台写入。"""
import json
from services.ai.prompts import prompt_settings, language
from services.ai.providers import registry


def generate_declaration_info(listing_description: str, material_cn: str, source: dict, fields) -> dict:
    try:
        frozen=prompt_settings.snapshot()
        spec=registry.resolve('declaration')
        with language.bind(frozen['config']):
            parts=[language.text('external.description',description=listing_description)]
            if material_cn:
                parts.append(language.text('external.material',material=material_cn))
            parts.append(language.text('external.variant',facts=json.dumps(source,ensure_ascii=False,default=str)))
            parts.append(language.text('external.fields',fields=', '.join(fields)))
        prompts = frozen['config']['prompts']
        messages=[{'role':'system','content':prompts['external_declaration']+'\n'+prompts['external_product_name']},
                  {'role':'user','content':'\n'.join(parts)}]
        snapshot={'version_id':frozen['version_id'],'hash':frozen['hash'],'messages':messages,'model_spec':spec}
        reply,_=registry.invoke({'model_spec':spec,'messages':messages,
                                 '_audit':{'conversation_id':None,'snapshot':snapshot}})
        raw=reply['content'].strip()

        # 清理可能的 markdown 代码块标记
        if raw.startswith("```"):
            lines = raw.split("\n")
            raw = "\n".join(lines[1:]) if len(lines) > 1 else raw
            if raw.endswith("```"):
                raw = raw[:-3]

        result = json.loads(raw)
        return {key:result.get(key) for key in fields} if isinstance(result,dict) else {}

    except Exception:
        # 调用方按店铺和 SKU 统一上报未生成的字段，不传递模型原文。
        return {}
