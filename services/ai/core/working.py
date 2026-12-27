"""对已交付的旧回包建立可追溯索引，原始审计及证据集合不变。"""
import json
from .budget import size
from .codec import dumps, digest


def summarize(value):
    """保留查询范围、覆盖缺口与可核对的引用。只取原文值，不生成指标结论。"""
    keys=('product_id','shop_id','asin','total','returned','offset','has_more','next_offset','status',
          'source','total_in_archive','requested_limit','report_end','source_limited','byte_limited','omitted','window','reason_code','read_at','data_hash','hash')
    result={k:value[k] for k in keys if k in value}
    if value.get('source_coverage') and size(value['source_coverage'])<=1200:
        result['source_coverage']=value['source_coverage']
    refs={}
    def visit(node):
        if isinstance(node,list):
            for item in node:
                visit(item)
        elif isinstance(node,dict):
            for key,child in node.items():
                if key in ('ref','evidence_id','evidence_ref','execution_id','evidence_refs'):
                    for ref in child if isinstance(child,list) else [child]:
                        if isinstance(ref,(str,int)):
                            refs[str(ref)]=None
                else:
                    visit(child)
    visit(value)
    result.update(reference_count=len(refs),sample_refs=list(refs)[:24])
    for field in ('queries','sections'):
        if isinstance(value.get(field),list):
            result[field]=[dict(tool=q.get('tool'),query=q.get('query'),result=summarize(q.get('result') or {}))
                           for q in value[field] if isinstance(q,dict)]
    rows=value.get('rows')
    if isinstance(rows,list):
        result['row_count']=len(rows)
        result['sample']=[{k:v for k,v in r.items() if k in ('sku','report_date','date','label','evidence_id',
                          'sales_qty','sales_amount','net_profit','ad_cost','status','ref','execution_id')
                          and isinstance(v,(int,float,str)) and len(str(v))<=120} for r in rows[:3] if isinstance(r,dict)]
    return result


def compact(messages, instruction):
    # 最新一次工具响应必须原样交付，压缩时保留模型消息和调用配对。
    last = max((i for i, m in enumerate(messages) if m.get('tool_calls')), default=-1)
    refs = {c['id']: c['function'] for m in messages for c in m.get('tool_calls', [])}
    saved = 0
    for i, message in enumerate(messages):
        if i >= last or message['role'] != 'tool' or size(message) < 4096:
            continue
        call = refs.get(message['tool_call_id'])
        if not call or call['name'] == 'submit_optimization_plan':
            continue
        result = json.loads(message['content'])
        if result.get('status') not in ('provided','partial') or result.get('archived'):
            continue
        index = summarize(result)
        index.update(call_id=message['tool_call_id'],arguments=call.get('arguments'),archived=True, original_hash=digest(result), tool=call['name'], instruction=instruction)
        reduced = dumps(index)
        diff = size(message['content']) - size(reduced)
        if diff > 0:
            saved += diff
            messages[i] = {**message, 'content':reduced}
    return saved
