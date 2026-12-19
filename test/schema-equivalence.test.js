'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');
const mongoose = require('mongoose');
const currentConverter = require('..');
const legacyConverter = require('./legacy-index');

const proto = path.join(__dirname, 'fixtures', 'schema-fixtures.proto');
const messageName = 'schemafixtures.Record';

function describeSchemaValue(value) {
  if (value instanceof mongoose.Schema) {
    return { nestedSchema: describeSchemaValue(value.obj) };
  }
  if (Array.isArray(value)) return value.map(describeSchemaValue);
  if (typeof value === 'function') return value.name;
  if (value && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, describeSchemaValue(item)]),
    );
  }
  return value;
}

test('protobufjs 7 produces the same schema tree as the protobufjs 5 converter', () => {
  const oldSchema = legacyConverter(proto, messageName);
  const newSchema = currentConverter(proto, messageName);

  assert.deepStrictEqual(
    describeSchemaValue(newSchema.obj),
    describeSchemaValue(oldSchema.obj),
  );
  assert.deepStrictEqual(newSchema.options.collation, oldSchema.options.collation);
});

test('root-relative imported protos keep resolving when a root is supplied', () => {
  const rootedProto = {
    root: path.join(__dirname, 'fixtures', 'rooted'),
    file: 'record.proto',
  };
  const oldSchema = legacyConverter(rootedProto, 'rootfixtures.Record');
  const newSchema = currentConverter(rootedProto, 'rootfixtures.Record');

  assert.deepStrictEqual(
    describeSchemaValue(newSchema.obj),
    describeSchemaValue(oldSchema.obj),
  );
});

test('all mapped scalar, repeated, map and nested fields retain their Mongoose types', () => {
  const schema = currentConverter(proto, messageName);
  const expectations = {
    bool_field: 'Boolean',
    string_field: 'String',
    bytes_field: 'String',
    int64_field: 'String',
    uint64_field: 'String',
    sint64_field: 'String',
    fixed64_field: 'String',
    sfixed64_field: 'String',
    int32_field: 'Number',
    uint32_field: 'Number',
    sint32_field: 'Number',
    fixed32_field: 'Number',
    sfixed32_field: 'Number',
    float_field: 'Number',
    double_field: 'Number',
    status: 'String',
    wrapped_string: 'String',
    created_at: 'Date',
    owner: 'ObjectId',
    required_name: 'String',
  };

  for (const [field, type] of Object.entries(expectations)) {
    assert.equal(schema.path(field).instance, type, field);
  }
  assert.equal(schema.path('labels').instance, 'Mixed');
  assert.equal(schema.path('nested.label').instance, 'String');
  assert.equal(schema.path('nested.score').instance, 'Number');
  assert.equal(schema.path('nested_list').instance, 'Array');
  assert.equal(schema.path('nested_list').schema.path('label').instance, 'String');
  assert.equal(schema.path('string_list').instance, 'Array');
  const stringList = schema.path('string_list');
  const stringListElement =
    stringList.caster ?? stringList.$embeddedSchemaType ?? stringList.embeddedSchemaType;
  assert.equal(stringListElement.instance, 'String');
});

test('oneof save hook selects the named member and validation rejects conflicting values', async () => {
  const schema = currentConverter(proto, messageName);
  const modelName = `ProtoSchemaEquivalence${Date.now()}`;
  const Model = mongoose.model(modelName, schema);
  const selected = new Model({
    selection: 'selected_text',
    selected_text: 'chosen',
    selected_count: 'also chosen',
    required_name: 'required',
  });

  await schema.s.hooks.execPre('save', selected, []);
  assert.equal(selected.selected_text, 'chosen');
  assert.equal(selected.selected_count, undefined);

  const invalid = Model.hydrate({
    selected_text: 'one',
    selected_count: 'two',
    required_name: 'required',
  });
  await assert.rejects(invalid.validate(), /Can only set one of the selection paths/);
  mongoose.deleteModel(modelName);
});

test.describe('proto3 optional fields', () => {
  const proto3OptionalProto = path.join(__dirname, 'fixtures', 'proto3-optional.proto');
  const proto3OptionalMessage = 'proto3optional.Record';
  let oldSchema;
  let newSchema;

  test.before(() => {
    oldSchema = legacyConverter(proto3OptionalProto, proto3OptionalMessage);
    newSchema = currentConverter(proto3OptionalProto, proto3OptionalMessage);
  });

  test.it('produces the same schema tree as the protobufjs 5 converter', () => {
    assert.deepStrictEqual(
      describeSchemaValue(newSchema.obj),
      describeSchemaValue(oldSchema.obj),
    );
  });

  test.it('keeps optional fields as plain paths without synthetic oneof paths', () => {
    assert.equal(newSchema.path('nickname').instance, 'String');
    assert.equal(newSchema.path('visits').instance, 'Number');
    assert.equal(newSchema.path('_nickname'), undefined);
    assert.equal(newSchema.path('_visits'), undefined);
  });

  test.it('adds oneof hooks only for the real oneof', () => {
    assert.equal(newSchema.path('choice').instance, 'String');
    assert.equal(
      newSchema.s.hooks._pres.get('save').length,
      oldSchema.s.hooks._pres.get('save').length,
    );
    assert.equal(
      newSchema.s.hooks._pres.get('validate').length,
      oldSchema.s.hooks._pres.get('validate').length,
    );
  });
});
