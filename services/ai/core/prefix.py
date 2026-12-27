"""预览和真实调用共享消息顺序。动态时间与预算不再打断稳定历史前缀。"""
from .codec import dumps


def initial(system,scope,history,question,memory=None):
    past={'past_question_answers':history}
    if memory and memory.get('limited'):
        past['history_coverage']={k:memory[k] for k in ('limited','omitted_turns','summary_omitted')}
    return [{'role':'system','content':system},
            {'role':'user','content':dumps(past)},
            {'role':'user','content':dumps({'current_scope':scope})},
            {'role':'user','content':question}]
