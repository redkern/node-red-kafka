# Generates nodes/<type>.html and nodes/locales/en-US/<type>.json from one spec, so the editor
# definition, the template ids and the message catalog cannot drift apart. Run: python3 scripts/gen/editor.py
import json, os
ROOT = os.path.join(os.path.dirname(__file__), '..', '..')
COLOR = '#C3C7EC'
CATEGORY = 'redkern kafka'

# field: (name, kind, default, label, extra)
# kinds: text, number, checkbox, select(options), config(type), textarea, password(credential), hidden
def F(name, kind, default=None, label=None, **extra):
    return dict(name=name, kind=kind, default=default, label=label or name, **extra)

NODES = [
 dict(type='redkern-kafka-broker', short='broker', config=True, palette='broker',
  label_expr='this.name || (this.brokers || "").split(",")[0] || this._("broker.paletteLabel")',
  tabs=True,
  fields=[
   F('name','text','', 'Name', tab='general', icon='tag'),
   F('brokers','text','', 'Brokers', tab='general', icon='server', required=True, placeholder='host1:9092,host2:9092 or ${KAFKA_BROKERS}', validate='brokers'),
   F('saslMechanism','select','none','SASL', tab='general', icon='lock', options=['none','PLAIN','SCRAM-SHA-256','SCRAM-SHA-512']),
   F('saslUsername','text','', 'Username', tab='general', icon='user'),
   F('saslPassword','password',None,'Password', tab='general', icon='key'),
   F('useTls','checkbox',False,'Use TLS', tab='general', icon='shield'),
   F('tlsCaPath','text','', 'CA file', tab='general', icon='file-o', placeholder='/etc/kafka/ca.pem'),
   F('tlsCa','password',None,'CA (PEM)', tab='general', icon='file-text-o'),
   F('tlsCertPath','text','', 'Cert file', tab='general', icon='file-o'),
   F('tlsCert','password',None,'Cert (PEM)', tab='general', icon='file-text-o'),
   F('tlsKeyPath','text','', 'Key file', tab='general', icon='file-o'),
   F('tlsKey','password',None,'Key (PEM)', tab='general', icon='file-text-o'),
   F('tlsKeyPassphrase','password',None,'Key passphrase', tab='general', icon='key'),
   F('tlsRejectUnauthorized','checkbox',True,'Verify certificates', tab='general', icon='check-square-o'),
   F('acks','select','all','Producer acks', tab='reliability', icon='check', options=['all','1','0']),
   F('idempotent','checkbox',True,'Idempotent producer', tab='reliability', icon='repeat'),
   F('sessionTimeoutMs','number',45000,'Session timeout (ms)', tab='reliability', icon='clock-o', min=6000),
   F('connectionTimeoutMs','number',10000,'Connect timeout (ms)', tab='reliability', icon='clock-o', min=1000),
   F('requestTimeoutMs','number',30000,'Request timeout (ms)', tab='reliability', icon='clock-o', min=1000),
   F('compression','select','none','Compression', tab='advanced', icon='compress', options=['none','gzip','snappy','lz4']),
   F('lingerMs','number',5,'Linger (ms)', tab='advanced', icon='hourglass-half', min=0),
   F('fetchMaxBytes','number',33554432,'Max fetch (bytes)', tab='advanced', icon='database', min=1048576),
   F('messageMaxBytes','number',1048576,'Message max (bytes)', tab='advanced', icon='database', min=1000),
   F('statisticsIntervalMs','number',15000,'Statistics (ms)', tab='advanced', icon='bar-chart', min=0),
  ]),
 dict(type='redkern-kafka-registry', short='registry', config=True, palette='registry',
  label_expr='this.name || this.url || this._("registry.paletteLabel")',
  fields=[
   F('name','text','', 'Name', icon='tag'),
   F('url','text','', 'URL', icon='globe', required=True, placeholder='https://registry:8081 or ${SCHEMA_REGISTRY_URL}', validate='url'),
   F('username','text','', 'Username', icon='user'),
   F('password','password',None,'Password', icon='key'),
   F('timeoutMs','number',5000,'Timeout (ms)', icon='clock-o', min=100),
   F('schemaRefreshMs','number',300000,'Refresh latest (ms)', icon='refresh', min=1000),
  ]),
 dict(type='redkern-kafka-consumer', short='consumer', palette='consumer', icon='redkern-kafka-consumer.svg', inputs=0, outputs=2,
  label_expr='this.name || this.topics || this.topicPattern || this._("consumer.paletteLabel")',
  output_labels=['consumer.ports.messages','consumer.ports.deserializeErrors'],
  tabs=True,
  fields=[
   F('name','text','', 'Name', tab='general', icon='tag'),
   F('broker','config','', 'Broker', tab='general', icon='server', ctype='redkern-kafka-broker', required=True),
   F('groupId','text','', 'Group ID', tab='general', icon='users', required=True),
   F('subscription','select','topics','Subscribe to', tab='general', icon='list', options=['topics','pattern']),
   F('topics','text','', 'Topics', tab='general', icon='tasks', placeholder='orders,payments'),
   F('topicPattern','text','', 'Topic regex', tab='general', icon='asterisk', placeholder='^events\\..*'),
   F('valueFormat','select','json','Value', tab='general', icon='file-code-o', options=['json','string','buffer','auto','registry']),
   F('registry','config','', 'Registry', tab='general', icon='book', ctype='redkern-kafka-registry'),
   F('keyFormat','select','string','Key', tab='general', icon='key', options=['string','buffer']),
   F('fromBeginning','checkbox',False,'From beginning', tab='general', icon='fast-backward', tip='consumer.tips.fromBeginning'),
   F('ackMode','select','manual','ACK mode', tab='reliability', icon='check-circle', options=['manual','auto'], tip='consumer.tips.ackMode'),
   F('maxInFlight','number',1000,'Max in flight', tab='reliability', icon='tachometer', min=1),
   F('commitIntervalMs','number',1000,'Commit every (ms)', tab='reliability', icon='clock-o', min=100),
   F('ackTimeoutMs','number',300000,'ACK timeout (ms)', tab='reliability', icon='hourglass-end', min=1000),
   F('onAckTimeout','select','block','On ACK timeout', tab='reliability', icon='exclamation-triangle', options=['block','dlq']),
   F('deserializeErrors','select','output','Bad records to', tab='reliability', icon='random', options=['output','dlq']),
   F('dlqTopic','text','', 'DLQ topic', tab='reliability', icon='inbox'),
   F('groupIdPrefix','text','', 'Group prefix', tab='advanced', icon='font', tip='consumer.tips.groupIdPrefix'),
   F('registryRetryMs','number',30000,'Registry retry (ms)', tab='advanced', icon='refresh', min=0),
   F('protoKeepCase','checkbox',True,'Keep proto field names', tab='advanced', icon='text-height'),
   F('legacyMsgFields','checkbox',False,'Legacy msg fields', tab='advanced', icon='history'),
  ]),
 dict(type='redkern-kafka-producer', short='producer', palette='producer', icon='redkern-kafka-producer.svg', inputs=1, outputs=1, variable_outputs='errorOutput',
  label_expr='this.name || this.topic || this._("producer.paletteLabel")',
  input_labels='producer.ports.record',
  output_labels=['producer.ports.sent','producer.ports.error'],
  align='right_if_no_outputs',
  tabs=True,
  fields=[
   F('name','text','', 'Name', tab='general', icon='tag'),
   F('broker','config','', 'Broker', tab='general', icon='server', ctype='redkern-kafka-broker', required=True),
   F('topic','text','', 'Topic', tab='general', icon='tasks', placeholder='msg.topic'),
   F('valueFormat','select','json','Value', tab='general', icon='file-code-o', options=['json','string','raw','avro','protobuf','protobuf-raw']),
   F('registry','config','', 'Registry', tab='general', icon='book', ctype='redkern-kafka-registry'),
   F('subject','text','', 'Subject', tab='general', icon='bookmark', placeholder='<topic>-value'),
   F('schemaVersion','text','latest','Version', tab='general', icon='code-fork', validate='version'),
   F('messageType','text','', 'Message type', tab='general', icon='cube'),
   F('protoSchema','textarea','', '.proto', tab='general', icon='file-code-o'),
   F('autoRegister','checkbox',False,'Auto-register', tab='general', icon='upload'),
   F('schemaText','textarea','', 'Schema', tab='general', icon='file-code-o'),
   F('concurrency','number',256,'Concurrency', tab='reliability', icon='tasks', min=1),
   F('maxQueue','number',10000,'Max queue', tab='reliability', icon='list-ol', min=0),
   F('errorOutput','checkbox',False,'Error output', tab='reliability', icon='sign-out'),
   F('traceHeaders','checkbox',True,'Trace headers', tab='advanced', icon='link'),
   F('protoKeepCase','checkbox',True,'Keep proto field names', tab='advanced', icon='text-height'),
   F('legacyMsgFields','checkbox',False,'Legacy msg fields', tab='advanced', icon='history'),
  ]),
 dict(type='redkern-kafka-ack', short='ack', palette='ack', icon='redkern-kafka-ack.svg', inputs=1, outputs=0, align='right',
  label_expr='this.name || this._("ack.paletteLabel")', input_labels='ack.ports.consumed',
  fields=[F('name','text','', 'Name', icon='tag')]),
 dict(type='redkern-kafka-dlq', short='dlq', palette='dlq', icon='redkern-kafka-dlq.svg', inputs=1, outputs=0, align='right',
  label_expr='this.name || this._("dlq.paletteLabel")', input_labels='dlq.ports.consumed',
  fields=[F('name','text','', 'Name', icon='tag')]),
 dict(type='redkern-kafka-history-reader', short='history', palette='history', icon='redkern-kafka-history.svg', inputs=1, outputs=1,
  label_expr='this.name || this.topic || this._("history.paletteLabel")', input_labels='history.ports.trigger', output_labels=['history.ports.records'],
  fields=[
   F('name','text','', 'Name', icon='tag'),
   F('broker','config','', 'Broker', icon='server', ctype='redkern-kafka-broker', required=True),
   F('topic','text','', 'Topic', icon='tasks'),
   F('partitions','text','', 'Partitions', icon='th', placeholder='all'),
   F('fromOffset','text','', 'From offset', icon='step-backward'),
   F('toOffset','text','', 'To offset', icon='step-forward'),
   F('fromTime','text','', 'From time', icon='calendar', placeholder='2026-11-20T10:00:00Z'),
   F('toTime','text','', 'To time', icon='calendar'),
   F('last','number',0,'Last N', icon='sort-amount-desc', min=0),
   F('maxMessages','number',1000,'Max messages', icon='list-ol', min=1),
   F('valueFormat','select','json','Value', icon='file-code-o', options=['json','string','buffer','auto','registry']),
   F('registry','config','', 'Registry', icon='book', ctype='redkern-kafka-registry'),
   F('keyFormat','select','string','Key', icon='key', options=['string','buffer']),
   F('protoKeepCase','checkbox',True,'Keep proto field names', icon='text-height'),
   F('timeoutMs','number',30000,'Timeout (ms)', icon='clock-o', min=1000),
  ]),
 dict(type='redkern-kafka-redrive', short='redrive', palette='redrive', icon='redkern-kafka-redrive.svg', inputs=1, outputs=1,
  label_expr='this.name || this.dlqTopic || this._("redrive.paletteLabel")', input_labels='redrive.ports.trigger', output_labels=['redrive.ports.summary'],
  fields=[
   F('name','text','', 'Name', icon='tag'),
   F('broker','config','', 'Broker', icon='server', ctype='redkern-kafka-broker', required=True),
   F('dlqTopic','text','', 'DLQ topic', icon='inbox'),
   F('target','text','', 'Target topic', icon='share', placeholder='source topic'),
   F('reason','select','', 'Reason', icon='filter', options=['','ack-timeout','deserialize','flow']),
   F('ratePerSec','number',100,'Rate (msg/s)', icon='tachometer', min=1),
   F('maxRedrives','number',3,'Max redrives', icon='repeat', min=1),
   F('limit','number',100000,'Max records', icon='list-ol', min=1),
  ]),
]

PALETTE_LABELS = {'broker':'kafka broker','registry':'registry','consumer':'consumer','producer':'producer','ack':'ack','dlq':'dlq','history':'history','redrive':'redrive'}
OPTION_LABELS = {
 'none':'none','PLAIN':'PLAIN','SCRAM-SHA-256':'SCRAM-SHA-256','SCRAM-SHA-512':'SCRAM-SHA-512','all':'all replicas','1':'leader','0':'none (fire and forget)',
 'gzip':'gzip','snappy':'snappy','lz4':'lz4','topics':'topic list','pattern':'regex','json':'JSON','string':'string','buffer':'Buffer','raw':'raw (Buffer or string)',
 'auto':'JSON, else string','registry':'Schema Registry (Avro, Protobuf)','avro':'Avro (Registry)','protobuf':'Protobuf (Registry)','protobuf-raw':'Protobuf (.proto in node)',
 'manual':'manual (at-least-once)','block':'pause and alert','dlq':'dead-letter topic','output':'second output','':'any',
 'ack-timeout':'ack-timeout','deserialize':'deserialize','flow':'flow'
}
OPTION_LABELS_AUTO = {'auto':'auto (at-most-once)'}

def esc(s): return s.replace('&','&amp;').replace('<','&lt;').replace('>','&gt;').replace('"','&quot;')

def gen(spec):
    t=spec['type']; short=spec['short']; cfg=spec.get('config',False)
    prefix='node-config-input-' if cfg else 'node-input-'
    cat={ short:{ 'paletteLabel':PALETTE_LABELS[spec['palette']], 'label':{}, 'placeholder':{}, 'option':{}, 'tabs':{'general':'General','reliability':'Reliability','advanced':'Advanced'}, 'ports':{}, 'tips':{}, 'errors':{} } }
    c=cat[short]
    defaults=[]; creds=[]
    for f in spec['fields']:
        n=f['name']
        if f['kind']=='password':
            creds.append(f'{n}: {{ type: "password" }}'); c['label'][n]=f['label']; continue
        if f['kind']=='hidden':
            defaults.append(f'{n}: {{ value: "" }}'); continue
        parts=[f'value: {json.dumps(f["default"])}']
        if f['kind']=='config':
            parts.append(f'type: "{f["ctype"]}"')
            if not f.get('required'): parts.append('required: false')
        if f.get('required'): parts.append('required: true')
        if f['kind']=='number': parts.append(f'validate: RED.validators.number()')
        v=f.get('validate')
        if v=='brokers': parts.append(r'validate: function (v) { return /^\s*\$\{[A-Za-z_][A-Za-z0-9_]*\}\s*$/.test(v) || /^\s*[^,\s]+:\d{1,5}(\s*,\s*[^,\s]+:\d{1,5})*\s*$/.test(v); }')
        if v=='url': parts.append(r'validate: function (v) { return /^\s*\$\{[A-Za-z_][A-Za-z0-9_]*\}\s*$/.test(v) || /^https?:\/\/\S+$/.test(v); }')
        if v=='version': parts.append(r'validate: function (v) { return v === "" || v === "latest" || /^[1-9]\d*$/.test(v); }')
        if f['kind']=='select': parts.append(f'validate: function (v) {{ return {json.dumps(f["options"])}.indexOf(v) !== -1; }}')
        defaults.append(f'{n}: {{ {", ".join(parts)} }}')
        c['label'][n]=f['label']
        if f.get('placeholder'): c['placeholder'][n]=f['placeholder']
        if f['kind']=='select':
            c['option'][n]={o:(OPTION_LABELS_AUTO.get(o) if (o=='auto' and n=='ackMode') else OPTION_LABELS.get(o,o)) for o in f['options']}
    if spec.get('variable_outputs'):
        defaults.append('outputs: { value: 1 }')
    c['label']['name']='Name'
    # tips
    tips={'consumer.tips.fromBeginning':'Applies only to a new group without committed offsets.',
          'consumer.tips.ackMode':'auto commits before the flow finishes: at-most-once. manual commits after redkern-kafka-ack: at-least-once, make downstream processing idempotent.',
          'consumer.tips.groupIdPrefix':'Set this only when continuing an existing group under its previous group ID.'}
    for f in spec['fields']:
        if f.get('tip'): c['tips'][f['name']]=tips[f['tip']]
    if cfg: c['tips']['env']='Infrastructure fields accept ${VAR} to take the value from the environment.'
    if short=='producer': c['tips']['formats']='Avro and Protobuf (Registry) need a registry config node. The subject defaults to <topic>-value.'
    if short=='consumer': c['tips']['ackNode']='In manual mode wire every successful path to a redkern-kafka-ack node.'
    if short=='dlq': c['tips']['manual']='Works with a consumer in manual ACK mode that has a DLQ topic.'
    if short=='ack': c['tips']['what']='Marks the consumed record as processed. Commits are batched by the consumer.'
    # ports
    ports={'consumer.ports.messages':'messages','consumer.ports.deserializeErrors':'deserialization errors','producer.ports.record':'record','producer.ports.sent':'sent','producer.ports.error':'error',
           'ack.ports.consumed':'consumed message','dlq.ports.consumed':'consumed message','history.ports.trigger':'trigger','history.ports.records':'records','redrive.ports.trigger':'trigger','redrive.ports.summary':'summary'}
    for key in [spec.get('input_labels')]+spec.get('output_labels',[]):
        if key: c['ports'][key.split('.')[-1]]=ports[key]
    # template
    rows=[]
    tabs=spec.get('tabs')
    if tabs:
        rows.append(f'<div class="form-row"><ul style="min-width: 500px; margin-bottom: 20px;" id="{t}-tabs"></ul></div>')
        rows.append(f'<div id="{t}-tabs-content">')
    current=None
    def close_tab():
        rows.append('</div>')
    for f in spec['fields']:
        if f['kind']=='hidden': continue
        if tabs and f.get('tab')!=current:
            if current: close_tab()
            current=f['tab']
            rows.append(f'<div id="{t}-tab-{current}" style="display: none;">')
        n=f['name']; i=f'{prefix}{n}'
        lab=f'<label for="{i}"><i class="fa fa-{f.get("icon","dot-circle-o")}"></i> <span data-i18n="{short}.label.{n}"></span></label>'
        ph=f' data-i18n="[placeholder]{short}.placeholder.{n}"' if f.get('placeholder') else ''
        if f['kind']=='checkbox':
            row=f'<div class="form-row"><label for="{i}"><i class="fa fa-{f.get("icon")}"></i> <span data-i18n="{short}.label.{n}"></span></label><input type="checkbox" id="{i}" style="display: inline-block; width: auto; vertical-align: top;"></div>'
        elif f['kind']=='select':
            opts=''.join(f'<option value="{esc(o)}" data-i18n="{short}.option.{n}.{o}"></option>' if o else f'<option value="" data-i18n="{short}.option.{n}."></option>' for o in f['options'])
            row=f'<div class="form-row">{lab}<select id="{i}" style="width: 70%;">{opts}</select></div>'
        elif f['kind']=='textarea':
            row=f'<div class="form-row node-text-editor-row">{lab}<input type="hidden" id="{i}"><div style="height: 160px; min-height: 120px;" class="node-text-editor" id="{t}-editor-{n}"></div></div>'
        elif f['kind']=='password':
            row=f'<div class="form-row">{lab}<input type="password" id="{i}" style="width: 70%;"></div>'
        elif f['kind']=='number':
            row=f'<div class="form-row">{lab}<input type="text" id="{i}" style="width: 70%;"{ph}></div>'
        else:
            row=f'<div class="form-row">{lab}<input type="text" id="{i}" style="width: 70%;"{ph}></div>'
        if f.get('tip'):
            row+=f'<div class="form-tips" data-i18n="{short}.tips.{n}"></div>'
        rows.append(row)
    if tabs:
        close_tab(); rows.append('</div>')
    for key in c['tips']:
        if key in ('env','formats','ackNode','manual','what'):
            rows.append(f'<div class="form-tips" data-i18n="{short}.tips.{key}"></div>')
    template='\n    '.join(rows)
    # editors
    editors=[f['name'] for f in spec['fields'] if f['kind']=='textarea']
    prep=[]
    if tabs:
        prep.append(f'''var tabs = RED.tabs.create({{ id: "{t}-tabs", onchange: function (tab) {{ $("#{t}-tabs-content").children().hide(); $("#" + tab.id).show(); }} }});
            ["general", "reliability", "advanced"].forEach(function (name) {{ tabs.addTab({{ id: "{t}-tab-" + name, label: node._("{short}.tabs." + name) }}); }});
            tabs.activateTab("{t}-tab-general");''')
    for n in editors:
        mode = 'protobuf' if n=='protoSchema' else 'json'
        prep.append(f'node.editor_{n} = RED.editor.createEditor({{ id: "{t}-editor-{n}", mode: "text", value: $("#{prefix}{n}").val() || "" }});')
    # dynamic visibility
    vis={'redkern-kafka-consumer':'''function sync() {
                var pattern = $("#node-input-subscription").val() === "pattern";
                $("#node-input-topics").closest(".form-row").toggle(!pattern);
                $("#node-input-topicPattern").closest(".form-row").toggle(pattern);
                $("#node-input-registry").closest(".form-row").toggle($("#node-input-valueFormat").val() === "registry");
                $("#node-input-protoKeepCase").closest(".form-row").toggle($("#node-input-valueFormat").val() === "registry");
                var manual = $("#node-input-ackMode").val() === "manual";
                ["maxInFlight", "commitIntervalMs", "ackTimeoutMs", "onAckTimeout"].forEach(function (f) { $("#node-input-" + f).closest(".form-row").toggle(manual); });
            }
            $("#node-input-subscription, #node-input-valueFormat, #node-input-ackMode").on("change", sync);
            sync();''',
     'redkern-kafka-producer':'''function sync() {
                var format = $("#node-input-valueFormat").val();
                var registry = format === "avro" || format === "protobuf";
                $("#node-input-registry, #node-input-subject, #node-input-schemaVersion, #node-input-autoRegister").closest(".form-row").toggle(registry);
                $("#node-input-messageType").closest(".form-row").toggle(format === "protobuf" || format === "protobuf-raw");
                $("#node-input-protoSchema").closest(".form-row").toggle(format === "protobuf-raw");
                $("#node-input-schemaText").closest(".form-row").toggle(registry && $("#node-input-autoRegister").is(":checked"));
            }
            $("#node-input-valueFormat, #node-input-autoRegister").on("change", sync);
            sync();''',
     'redkern-kafka-broker':'''function sync() {
                var sasl = $("#node-config-input-saslMechanism").val() !== "none";
                $("#node-config-input-saslUsername, #node-config-input-saslPassword").closest(".form-row").toggle(sasl);
                var tls = $("#node-config-input-useTls").is(":checked");
                ["tlsCaPath", "tlsCa", "tlsCertPath", "tlsCert", "tlsKeyPath", "tlsKey", "tlsKeyPassphrase", "tlsRejectUnauthorized"].forEach(function (f) { $("#node-config-input-" + f).closest(".form-row").toggle(tls); });
            }
            $("#node-config-input-saslMechanism, #node-config-input-useTls").on("change", sync);
            $("#node-config-input-tlsRejectUnauthorized").on("change", function () {
                if (!$(this).is(":checked")) RED.notify(node._("broker.errors.insecure"), "warning");
            });
            sync();''',
     'redkern-kafka-history-reader':'''$("#node-input-valueFormat").on("change", function () {
                $("#node-input-registry, #node-input-protoKeepCase").closest(".form-row").toggle($(this).val() === "registry");
            }).trigger("change");'''}
    if t in vis: prep.append(vis[t])
    if t=='redkern-kafka-broker': c['errors']['insecure']='Certificate verification is off. Use this only for tests: the connection can be intercepted.'
    save=[]; cancel=[]
    for n in editors:
        save.append(f'$("#{prefix}{n}").val(node.editor_{n}.getValue()); node.editor_{n}.destroy(); delete node.editor_{n};')
        cancel.append(f'node.editor_{n}.destroy(); delete node.editor_{n};')
    if spec.get('variable_outputs'):
        save.append(f'node.outputs = $("#node-input-{spec["variable_outputs"]}").is(":checked") ? 2 : 1;')
    props=[]
    props.append(f'category: "{"config" if cfg else CATEGORY}"')
    props.append(f'color: "{COLOR}"')
    props.append('defaults: {\n                ' + ',\n                '.join(defaults) + '\n            }')
    if creds: props.append('credentials: {\n                ' + ',\n                '.join(creds) + '\n            }')
    if not cfg:
        props.append(f'inputs: {spec["inputs"]}')
        props.append(f'outputs: {spec["outputs"]}')
        props.append(f'icon: "{spec["icon"]}"')
    props.append(f'paletteLabel: function () {{ return this._("{short}.paletteLabel"); }}')
    props.append(f'label: function () {{ return {spec["label_expr"]}; }}')
    if not cfg:
        props.append('labelStyle: function () { return this.name ? "node_label" : "node_label_italic"; }')
    if spec.get('input_labels'):
        props.append(f'inputLabels: function () {{ return this._("{spec["input_labels"]}"); }}')
    if spec.get('output_labels'):
        ol=spec['output_labels']
        if spec.get('variable_outputs'):
            props.append(f'outputLabels: function (index) {{ return index === 0 ? this._("{ol[0]}") : this._("{ol[1]}"); }}')
        else:
            props.append('outputLabels: function (index) { return [' + ', '.join(f'this._("{k}")' for k in ol) + '][index]; }')
    if spec.get('align')=='right': props.append('align: "right"')
    props.append('oneditprepare: function () {\n            var node = this;\n            ' + '\n            '.join(prep) + '\n        }')
    if save: props.append('oneditsave: function () {\n            var node = this;\n            ' + '\n            '.join(save) + '\n        }')
    if cancel: props.append('oneditcancel: function () {\n            var node = this;\n            ' + '\n            '.join(cancel) + '\n        }')
    js='{\n            ' + ',\n            '.join(props) + '\n        }'
    html=f'''<script type="text/javascript">
(function () {{
    "use strict";
    RED.nodes.registerType("{t}", {js});
}})();
</script>

<script type="text/html" data-template-name="{t}">
    {template}
</script>
'''
    open(os.path.join(ROOT,'nodes',f'{t}.html'),'w').write(html)
    open(os.path.join(ROOT,'nodes','locales','en-US',f'{t}.json'),'w').write(json.dumps(cat,indent=2)+'\n')

for spec in NODES: gen(spec)
print('generated', len(NODES))
