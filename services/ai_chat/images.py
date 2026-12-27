"""私有图片仅经 ERP 同源接口上传，检查后保留经转码的个人副本。"""
from services.ai import database
import base64
import hashlib
import io
import re
import uuid
from services.ai.conversations import personal_access
from PIL import Image,ImageOps
from services.listing_performance.common import DomainError

LIMIT=8*1024*1024


def save(actor,raw):
    if not raw or len(raw)>LIMIT:raise DomainError('图片为空或超过8 MB')
    try:
        with Image.open(io.BytesIO(raw),formats=['JPEG','PNG','WEBP','GIF']) as source:
            if source.width*source.height>20000000 or getattr(source,'is_animated',False):
                raise DomainError('请上传2000万像素以内的静态图片')
            image=ImageOps.exif_transpose(source).convert('RGBA')
            canvas=Image.new('RGB',image.size,'white')
            canvas.paste(image,mask=image.getchannel('A'))
            def encode(width,quality):
                canvas.thumbnail((width,width),Image.Resampling.LANCZOS)
                buf=io.BytesIO()
                canvas.save(buf,'JPEG',quality=quality,optimize=True)
                return buf.getvalue()
            data=encode(2048,90)
            preview=encode(240,80)
    except (OSError,ValueError,Image.DecompressionBombError):raise DomainError('图片损坏或不支持该格式') from None
    sha=hashlib.sha256(data).hexdigest()
    with database.transaction(True) as cur:
        cur.execute("""INSERT INTO ai_chat_images (id,owner_user_id,sha256,mime,image_data,preview_data,created_at)
            VALUES (%s,%s,%s,'image/jpeg',%s,%s,UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE created_at=UTC_TIMESTAMP(3)""",
            (uuid.uuid4().hex,actor,sha,data,preview))
        cur.execute('SELECT id FROM ai_chat_images WHERE owner_user_id=%s AND sha256=%s',(actor,sha))
        return cur.fetchone()


def bind(cur,actor,ids,tid):
    if not isinstance(ids,list) or len(ids)>6 or not all(isinstance(i,str) and re.fullmatch('[a-f0-9]{32}',i) for i in ids) or len(set(ids))!=len(ids):
        raise DomainError('每次最多6张不同图片')
    for iid in ids:
        cur.execute('SELECT id FROM ai_chat_images WHERE owner_user_id=%s AND id=%s FOR UPDATE',(actor,iid))
        if not cur.fetchone():raise DomainError('附件不可用，请重新上传',404)
        cur.execute('INSERT INTO ai_chat_image_links (task_id,image_id) VALUES (%s,%s)',(tid,iid))


def read(actor,iid,preview=False):
    column='preview_data' if preview else 'image_data'
    with database.transaction() as cur:
        cur.execute('SELECT '+column+' data FROM ai_chat_images WHERE id=%s AND owner_user_id=%s',(iid,actor))
        row=cur.fetchone()
        if not row:raise DomainError('图片不存在',404)
        cur.execute('''SELECT DISTINCT t.conversation_id FROM ai_chat_image_links l
            JOIN ai_tasks t ON t.id=l.task_id WHERE l.image_id=%s''',(iid,))
        refs=cur.fetchall()
    for ref in refs:
        try:personal_access.require(actor,ref['conversation_id'])
        except DomainError:continue
        break
    else:
        if refs:raise DomainError('图片不可用',404)
    return row['data']


def cleanup():
    with database.transaction(True) as cur:
        cur.execute("""DELETE FROM ai_chat_images WHERE created_at<DATE_SUB(UTC_TIMESTAMP(3),INTERVAL 24 HOUR)
            AND NOT EXISTS (SELECT 1 FROM ai_chat_image_links WHERE image_id=ai_chat_images.id) LIMIT 100""")


def expand(messages,actor,ids):
    """仅发送时将引用转为图片；不将 Base64 写入审计或文本记忆。"""
    blocks=[]
    for iid in ids:
        data=base64.b64encode(read(actor,iid)).decode('ascii')
        blocks.append({'type':'image_url','image_url':{'url':'data:image/jpeg;base64,'+data}})
    result=list(messages)
    for i,row in enumerate(result):
        if row.get('attachment_ids')==ids:
            result[i]={'role':'user','content':([{'type':'text','text':row['content']}] if row['content'] else [])+blocks}
            break
    return result
