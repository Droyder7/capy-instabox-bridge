import {mkdirSync,readFileSync,writeFileSync,renameSync} from 'node:fs';
import {join} from 'node:path';
import {safeCursor,safeId} from './api.js';
export function state(dir){
  mkdirSync(dir,{recursive:true,mode:0o700});const path=join(dir,'cursor.json');let rows=new Map();
  try {
    const doc=JSON.parse(readFileSync(path,'utf8'));if(doc.version!==1||!Array.isArray(doc.rows))throw Error('invalid_state');
    for(const [id,v] of doc.rows){
      if(!safeId(id)||!v||!safeCursor(v.cursor)||!Array.isArray(v.seen)||!v.seen.every(safeCursor))throw Error('invalid_state');
      rows.set(id,v);
    }
  } catch(e) {if(e.code!=='ENOENT')throw Error('unreadable_state');}
  return {
    get:id=>rows.get(id),
    commit(id,cursor,messageId){
      if(!safeCursor(cursor))return false;
      let prev=rows.get(id);const duplicate=prev?.cursor===cursor || (messageId && prev?.seen.includes(messageId));
      if(prev?.cursor===cursor)return false;
      const seen=[...(prev?.seen||[])];if(messageId&&safeCursor(messageId)&&!seen.includes(messageId))seen.push(messageId);
      rows.set(id,{cursor,seen:seen.slice(-32)});
      const tmp=path+'.tmp';writeFileSync(tmp,JSON.stringify({version:1,rows:[...rows]}),{mode:0o600});renameSync(tmp,path);
      return !duplicate;
    }
  };
}
