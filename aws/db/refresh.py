"""Glue entry point appended to the JDBC helpers during deployment."""
parser.add_argument('--passes',type=int,choices=[1,2],default=1)
args, _ = parser.parse_known_args()
db = connect(credentials(args.loader))
try:
    original = None
    for i in range(args.passes):
        result = json.loads(scalar(db.createStatement(),'SELECT stage.refresh_warehouse()::text'))
        stable = {k:v for k,v in result.items() if k not in ('changes','run_id')}
        if original is not None and (original != stable or any(result['changes'])):
            raise RuntimeError('Warehouse replay changed data')
        db.commit()
        original = stable
        print('RetailXWarehouse '+json.dumps(result),flush=True)
finally:
    db.close()
