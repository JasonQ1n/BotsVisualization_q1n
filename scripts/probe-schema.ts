import {homedir} from 'node:os';import {join} from 'node:path';import {openReadOnly,probe} from '../src/worker/adapters/schema-probe';
const root=process.platform==='darwin'?join(homedir(),'Library','Application Support','orca'):join(homedir(),'.config','orca');const db=await openReadOnly(join(root,'orchestration.db'),[root]);try{console.log(JSON.stringify(probe(db),null,2));}finally{db.close();}
