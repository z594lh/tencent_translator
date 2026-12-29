"""在资料构建时固定已发布的文字版本。"""
from functools import wraps
from services.ai.prompts.language import render_tree, external_tree, bind, refresh_hashes


def freeze_build(function):
    """资料和提示词固定同一版本；运行中或配置发布均不覆盖既有任务。"""
    @wraps(function)
    def wrapped(*args, **kwargs):
        # 配置服务依赖目录而不依赖资料构建；运行时入口解析以避免模块初始化顺序依赖。
        from services.ai.prompts import prompt_settings
        frozen = kwargs.pop('_frozen',None) or prompt_settings.snapshot()
        with bind(frozen['config']):
            pack, data = render_tree(function(*args, **kwargs))
            pack, data = external_tree(pack), external_tree(data)
        refresh_hashes(pack, data)
        data['text_snapshot'] = frozen
        return pack, data
    return wrapped
