"""讨论、方案与托管任务按商品与资料域冻结。一个实例只存在于一次运行中，不跨会话缓存。"""
from services.ai.prompts.freeze import freeze_build
from datetime import datetime, timezone
from core.validation import DomainError
from services.ai.commerce import facts, dataset
from services.ai.conversations import conversation_store
from services.ai.prompts import language
from services.ai.plans import management_context
from services.ai.tools import competitors, storage
from services.ai.core.codec import digest

FIELDS = {
    'inventory': ('inventory',),
    'business': ('business',),
    'pricing': ('pricing','offers'),
    'keywords': ('keywords',),
    'advertising': ('ads','relationships','current_settings'),
    'operations': ('recent_operations',),
    'storage': ('storage_fees',),
    'competitors': ('competitors',),
}
SETTINGS = {'advertising','pricing','business'}
OBSERVATIONS = SETTINGS | {'keywords','history'}
NEEDS = {
    'get_asin_overview': {'inventory'}, 'read_listing': set(),
    'read_business': {'business'}, 'read_pricing': {'pricing'}, 'simulate_price': {'pricing'},
    'read_advertising': {'advertising'}, 'read_operations': {'operations'},
    'read_keywords': {'keywords'}, 'read_keyword_history': {'keywords'},
    'read_ad_actions': {'advertising'}, 'read_current_settings': SETTINGS, 'read_observations': OBSERVATIONS,
    'read_plan_history': OBSERVATIONS, 'submit_optimization_plan': OBSERVATIONS, 'read_storage_fees': {'storage'},
    'read_competitors': {'competitors'}, 'read_chat_history': set(),
}


@freeze_build
def load_domains(row, clock, domains):
    pack = facts.load({'shop_id':row['shop_id'], 'asin':row['asin'], 'report_date':clock['report_end']},
                      sections=domains & facts.repo.SECTIONS)
    if conversation_store.scope(pack['identity'])[1] != row['scope_key'] or pack['identity']['skus'] != [row['sku']]:
        raise DomainError('查询期间商品范围变化',409)
    data = dataset.build(pack)
    if 'competitors' in domains:
        competitors.attach(data,clock['now'])
    if 'storage' in domains:
        storage.attach(data,clock['now'])
    return pack,data


@freeze_build
def attach_history(pack, data, row, clock):
    info = {**clock,'managed_id':row['id'],'run_id':clock.get('run_id',0)}
    management_context.attach(data,management_context.build(pack,data,info))
    return pack,data


class ProductSnapshot:
    def __init__(self, row, clock, frozen):
        self.row, self.clock, self.frozen = row, clock, frozen
        self.versions = {}
        self.pack = self.data = None

    @staticmethod
    def required(name, enabled):
        if name == 'get_operation_overview':
            need = {'inventory'}
            for tool in ('read_advertising','read_business','read_pricing','read_keywords','read_observations','read_competitors'):
                if tool in enabled:
                    need.update(NEEDS[tool])
        else:
            need = NEEDS.get(name,set())
        return need

    def ensure(self, name, enabled):
        missing = self.required(name,enabled) - self.versions.keys()
        try:
            if self.data is None or missing - {'history'}:
                self._extend(missing)
            if 'history' in missing:
                pack,data = attach_history(self.pack,self.data,self.row,self.clock,_frozen=self.frozen)
                self.pack.update(pack)
                self.data.update(data)
                self._mark('history', self.data['content']['management_context'])
        except DomainError:
            raise DomainError(self.frozen['config']['prompts']['assistant_data_error'],422) from None
        self.data['snapshot_versions']=self.versions
        return self.data

    def dispatch(self, ctx, menu, name, args):
        """方案保留同一个已读证据集合。批量工具也逐项按域冻结。"""
        from .registry import dispatch
        ctx.snapshot=self
        if name in menu['names']:
            ctx.data=self.ensure(name,menu['names'])
        try:
            return dispatch(ctx,menu,name,args)
        finally:
            ctx.snapshot_versions=dict(self.versions)

    def _mark(self, domain, content):
        self.versions[domain] = {'read_at':datetime.now(timezone.utc).isoformat(), 'hash':digest(content)}

    def _extend(self, missing):
        pack,data = load_domains(self.row,self.clock,missing,_frozen=self.frozen)
        if self.data is None:
            self.pack,self.data = pack,data
            self._mark('listing',data['content']['listing'])
        else:
            original = self.data['content']
            for domain in missing - {'history'}:
                for key in FIELDS[domain]:
                    original[key] = data['content'][key]
                    if key in pack:
                        self.pack[key] = pack[key]
            if 'advertising' in missing:
                self.pack['current_entities'] = pack['current_entities']
                self.pack['unmapped_historical_links']=pack['unmapped_historical_links']
                self.pack['time']=original['time']=pack['time']
            if 'pricing' in missing:
                self.pack['unit_profit_references']=pack['unit_profit_references']
            if 'keywords' in missing:
                self.pack['keywords'] = pack['keywords']
            original['gaps'].extend(g for g in data['content']['gaps'] if g not in original['gaps'])
            self.pack['gaps']=list(original['gaps'])
            for ref,value in data['evidence'].items():
                self.data['evidence'].setdefault(ref,value)
            if missing & SETTINGS:
                # 跨域的设置引用须由同一份冻结事实重建，不能沿用首读时的空证据。
                with language.bind(self.frozen['config']):
                    self.data['catalog']=language.external_tree(language.render_tree(dataset.catalog.build(self.pack)))
            original['action_catalog'] = self.data['catalog']
            for ref,value in data['content']['evidence_index'].items():
                original['evidence_index'].setdefault(ref,value)
            language.refresh_hashes(self.pack,self.data)
        for domain in missing - {'history'}:
            self._mark(domain,[data['content'][key] for key in FIELDS[domain]])
