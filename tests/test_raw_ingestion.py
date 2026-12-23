"""Exercise the Glue writer offline without importing Spark or contacting AWS."""
import ast
import json
import unittest
from pathlib import Path

source = Path(__file__).resolve().parents[1]/'aws/db/ingest.py'
tree = ast.parse(source.read_text())
tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'write_raw']
namespace = {'json': json}
exec(compile(tree, str(source), 'exec'), namespace)
write_raw = namespace['write_raw']


class DirectRaw(unittest.TestCase):
    def setUp(self):
        self.new = dict(key='sales.csv', version='v2', rows=3)
        self.old = dict(key='prior.csv', version='v1', rows=1)
        self.fresh = [dict(key='sales.csv', version='v2', file_id=17)]
        self.rows = [('T1,"A,B"\r\n', {'id':'T1','name':'A,B'}),
                     ('T2,"two\nlines"\n', {'id':'T2','name':'two\nlines'}),
                     ('T3,₹', {'id':'T3','name':'₹'})]
        self.chunks = []
        self.finished = False

    def call(self, sql, attempt, *args):
        self.assertEqual(attempt, 'attempt')
        if 'stage.prepare_raw' in sql:
            return json.dumps(self.fresh)
        if 'stage.append_raw' in sql:
            fid, start, doc = args
            self.chunks.append((fid,start,json.loads(doc)))
            return str(len(json.loads(doc)))
        self.assertIn('stage.load_batch',sql)
        self.finished = True
        return '{"raw":3}'

    def test_mixed_delivery_and_record_boundaries(self):
        result = write_raw([(self.old,self.rows[:1]),(self.new,self.rows)], {}, 'attempt', self.call, 2)
        self.assertEqual(result['raw'],3)
        self.assertEqual([(fid,start) for fid,start,_ in self.chunks],[('17','1'),('17','3')])
        written = [r for _,_,chunk in self.chunks for r in chunk]
        self.assertEqual(written,[dict(line=line.rstrip('\r\n'),fields=f) for line,f in self.rows])

    def test_replay_sends_no_rows(self):
        self.fresh = []
        write_raw([(self.new,self.rows)], {}, 'attempt', self.call)
        self.assertEqual(self.chunks,[])
        self.assertTrue(self.finished)

    def test_zero_sales_file(self):
        write_raw([(dict(self.new,rows=0),[])], {}, 'attempt', self.call)
        self.assertTrue(self.finished)
        self.assertFalse(self.chunks)

    def test_missing_version(self):
        with self.assertRaisesRegex(ValueError,'Missing registered file'):
            write_raw([(dict(self.new,version='other'),self.rows)], {}, 'attempt', self.call)
        self.assertFalse(self.finished)

    def test_short_write(self):
        def short(sql,*args):
            return '0' if 'append_raw' in sql else self.call(sql,*args)
        with self.assertRaisesRegex(ValueError,'insert count mismatch'):
            write_raw([(self.new,self.rows)], {}, 'attempt', short)
        self.assertFalse(self.finished)
