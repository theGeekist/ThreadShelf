import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseConversationGroups } from '../src/parser.ts';

const msg = (id, role, text) => ({id,author:{role},content:{content_type:'text',parts:[text]}});
const node = (id,parent,message) => ({id,parent,message,children:[]});

test('reconciled trees preserve alternate branches and deduplicate native message variants', () => {
  const conversation = {
    id:'reconciled-chat', title:'Branches', current_node:'b',
    threadshelf_reconciled_tree:true,
    mapping:{
      a:node('a',null,msg('question','user','Question shared by both branches')),
      b:node('b','a',msg('answer','assistant','Current answer')),
      c:node('c','a',msg('answer','assistant','Historical answer')),
      d:node('d',null,msg('question','user','Question shared by both branches')),
      e:node('e','d',msg('answer','assistant','Historical answer')),
      f:node('f','a',msg('different-answer','assistant','Historical answer')),
      g:node('g','a',msg('tool','tool','Tool result')),
    },
  };
  const result = parseConversationGroups([conversation]);
  assert.equal(result.error,undefined);
  assert.equal(result.conversations.length,1);
  const turns=result.conversations[0].turns;
  assert.deepEqual(turns.map(t=>t.user??t.ai),[
    'Question shared by both branches','Current answer','Historical answer','Historical answer'
  ]);
  assert.equal(result.conversations[0].key,'openai:reconciled-chat');
  const legacy=parseConversationGroups([{...conversation,threadshelf_reconciled_tree:false}]);
  assert.deepEqual(legacy.conversations[0].turns.map(t=>t.user??t.ai),['Question shared by both branches','Current answer']);
});

test('reconciled branch indexing respects role filters',()=>{
  const row={id:'chat',current_node:'a',threadshelf_reconciled_tree:true,mapping:{
    a:node('a',null,msg('a','user','User question')),
    b:node('b','a',msg('b','assistant','Alternate response'))
  }};
  const result=parseConversationGroups([row],{includeUser:false});
  assert.deepEqual(result.conversations[0].turns.map(t=>t.ai),['Alternate response']);
});
