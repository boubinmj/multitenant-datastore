import json

#create handle event

def handler(event, context):
    method = event['method']
    resource = event['resource']

    if (method, resource)  == ('POST','/tenants'):
        return create_tenant(event)

    return {'statusCode': 400, 'body': json.dumps({'error': 'Bad Request'})}

def create_tenant(event):
    try:
        body = json.loads(event['body'])
        tenant_id = body['tenant_id']
        if not(tenant_id.isdigit()):
            return {'statusCode': 400, 'body': json.dumps({'error': 'Bad Request'})}
    except json.decoder.JSONDecodeError:
        return {'statusCode': 400, 'body': json.dumps({'error': 'Bad Request'})}