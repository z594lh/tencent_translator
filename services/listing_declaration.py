"""商品申报使用独立模型场景，无会话、工具和平台写入。"""
import json
from services.ai.prompts import prompt_settings, language
from services.ai.providers import registry


def generate_declaration_info(listing_description: str, material_cn: str = "") -> dict:
    try:
        frozen=prompt_settings.snapshot()
        spec=registry.resolve('declaration')
        with language.bind(frozen['config']):
            parts=[language.text('external.description',description=listing_description)]
            if material_cn:
                parts.append(language.text('external.material',material=material_cn))
        messages=[{'role':'system','content':frozen['config']['prompts']['external_declaration']},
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
        return {
            "name_cn": result.get("name_cn", ""),
            "name_en": result.get("name_en", ""),
            "material_cn": result.get("material_cn", material_cn),
            "material_en": result.get("material_en", ""),
            "hs_code": result.get("hs_code", ""),
            "purpose": result.get("purpose", ""),
        }

    except Exception as exc:
        code=getattr(exc,'code',type(exc).__name__)
        return {"name_cn":"","name_en":"","material_cn":material_cn,"material_en":"","hs_code":"","purpose":"",
                "error":"申报资料生成失败，请核对模型配置和用量记录（"+str(code)+"）"}
