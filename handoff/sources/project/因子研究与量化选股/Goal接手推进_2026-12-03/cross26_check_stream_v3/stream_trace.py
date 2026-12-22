"""One-node gzip JSON decoding and exact bounds projection for the frozen checker."""
import gzip,io,json


def unique_object(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('DUPLICATE_JSON_OBJECT_KEY:'+key)
        result[key]=value
    return result


class RootMappingReader:
    """A strict root mapping parser; retain at most one decoded node at a time."""
    def __init__(self,stream,chunk=64*1024):
        self.stream=stream;self.chunk=chunk;self.buffer='';self.position=0;self.eof=False
        self.decoder=json.JSONDecoder(object_pairs_hook=unique_object)
    def more(self):
        if self.eof:return False
        if self.position:self.buffer=self.buffer[self.position:];self.position=0
        text=self.stream.read(self.chunk)
        if not text:self.eof=True;return False
        self.buffer+=text;return True
    def spaces(self):
        while True:
            while self.position<len(self.buffer) and self.buffer[self.position] in ' \t\r\n':self.position+=1
            if self.position<len(self.buffer) or not self.more():return
    def literal(self,wanted):
        self.spaces()
        if self.position>=len(self.buffer) or self.buffer[self.position]!=wanted:raise ValueError('JSON_EXPECTED:'+wanted)
        self.position+=1
    def value(self):
        self.spaces()
        while True:
            try:value,end=self.decoder.raw_decode(self.buffer,self.position)
            except json.JSONDecodeError as exc:
                if self.more():continue
                raise ValueError('TRUNCATED_OR_INVALID_JSON_VALUE') from exc
            self.position=end
            return value
    def members(self):
        self.literal('{');seen=set();self.spaces()
        if self.position<len(self.buffer) and self.buffer[self.position]=='}':self.position+=1
        else:
            while True:
                self.spaces()
                if self.position>=len(self.buffer) or self.buffer[self.position]!='"':raise ValueError('ROOT_NODE_ID_MUST_BE_JSON_STRING')
                name=self.value()
                if name in seen:raise ValueError('DUPLICATE_TRACE_NODE_ID:'+name)
                seen.add(name);self.literal(':');value=self.value()
                # Release the consumed source text before handing the one decoded node out.
                self.buffer=self.buffer[self.position:];self.position=0
                yield name,value
                del value
                self.spaces()
                if self.position>=len(self.buffer):raise ValueError('TRUNCATED_ROOT_MAPPING')
                sep=self.buffer[self.position];self.position+=1
                if sep=='}':break
                if sep!=',':raise ValueError('EXPECTED_COMMA_OR_ROOT_END')
        # Draining through EOF checks UTF8, gzip CRC, concatenated members and trailing bytes.
        while True:
            self.spaces()
            if self.position<len(self.buffer):raise ValueError('TRAILING_JSON_GARBAGE')
            if self.eof:break
            self.more()


def compact_dependencies(root):
    compact={}
    for field,groups in root['leaf_ranges'].items():
        low=high=None;count=0
        for _,inner in groups:
            for a,b in inner:
                if not a<=b:raise ValueError('INVALID_LEAF_SPAN')
                low=a if low is None else min(low,a);high=b if high is None else max(high,b);count+=1
        if not count:raise ValueError('EMPTY_FIELD_LEAF_SPANS')
        # Original ranges() discards native and uses only exact per-field extrema.
        compact[field]=[[None,[[low,high]]]]
    return dict(leaf_ranges=compact,parent_node_ids=root['parent_node_ids'])


def project_node(node):
    return dict(index=node['index'],qualification_source=node['qualification_source'],
        qualified_reference_n=node['qualified_reference_n'],held_reasons=node['held_reasons'],
        latest_required_clock=node['latest_required_clock'],
        direct_dependencies=compact_dependencies(node['direct_dependencies']),
        **({k:node[k] for k in ('local_trace_sha256','local_trace_atoms') if k in node}))


def stream_bytes(raw,*,chunk=64*1024):
    nodes={}
    with gzip.GzipFile(fileobj=io.BytesIO(raw),mode='rb') as compressed:
        with io.TextIOWrapper(compressed,encoding='utf-8',errors='strict',newline='') as text:
            for name,node in RootMappingReader(text,chunk).members():
                nodes[name]=project_node(node)
                del node
    return nodes


def stream_trace(ref,cap,read):
    # The original checker reader verifies path/size/SHA on the complete compressed file.
    raw=read(ref,cap)
    return stream_bytes(raw)
