'use strict';

const path = require('node:path');
const fs = require('node:fs');
const protobuf = require('protobufjs');
const mongoose = require('mongoose');
const isEmpty = require('lodash.isempty');
const debug = require('debug')('@ortoo/protobuf-to-mongoose');

const Schema = mongoose.Schema;
const ObjectId = mongoose.Types.ObjectId;

const COLLATION_OPTIONS = {
  locale: 'en',
  caseLevel: false,
  strength: 1,
};

module.exports = schemaFromProtoSync;
module.exports.COLLATION_OPTIONS = COLLATION_OPTIONS;

const maxDate = new Date('2099-12-31T23:59:59.999Z');
const minDate = new Date('1800-01-01T00:00:00.000Z');
const sensibleDateValidator = {
  message:
    'validation of `{PATH}` failed with value `{VALUE}` - the date is either waaay in the future or waaay in the past and therefore almost certainly incorrect',
  validator: (val) => val <= maxDate && val >= minDate,
};

function schemaFromProtoSync(fname, messageName) {
  const filename =
    typeof fname === 'string' ? fname : path.join(fname.root, fname.file);
  debug('Generating schema from', filename);
  const rootDirectory = typeof fname === 'string' ? path.dirname(fname) : fname.root;
  const root = new protobuf.Root();
  root.resolvePath = (origin, target) => {
    const rootedPath = path.resolve(rootDirectory, target);
    if (fs.existsSync(rootedPath)) {
      return rootedPath;
    }
    return path.resolve(path.dirname(origin), target);
  };
  root.loadSync(filename, { keepCase: true });

  if (messageName) {
    return createSchema(messageName);
  }
  return createSchema;

  function createSchema(name) {
    const message = root.lookupType(name);
    const completedSchemas = new Map();
    const oneOfRefs = [];
    const validators = [];
    const schema = new Schema(schemaFromMessage(message, ''), {
      id: false,
      collation: COLLATION_OPTIONS,
    });

    for (const middleware of oneOfRefs) schema.pre('save', middleware);
    for (const validator of validators) schema.pre('validate', validator);
    return schema;

    function schemaFromMessage(type, prefix, parentRepeated) {
      if (completedSchemas.has(type)) {
        return completedSchemas.get(type);
      }

      const object = {};
      for (const field of type.fieldsArray) {
        const options = field.options || {};
        if (
          options['(virtual)'] ||
          (field.name === '_id' && (!prefix || parentRepeated))
        ) {
          continue;
        }

        let value = {};
        let typeName =
          field.resolvedType?.constructor.name === 'Enum'
            ? 'enum'
            : field.resolvedType
              ? field.resolvedType.name
              : field.type;
        let repeated = field.repeated;
        let resolvedType = field.resolvedType;
        let isMap = field.map;

        const wrapperMatch = typeName.match(/^(\w+)(Array|Value|Map)$/);
        const valueField = wrapperMatch ? resolvedType?.fields.value : undefined;
        if (valueField) {
          typeName =
            valueField.resolvedType?.constructor.name === 'Enum'
              ? 'enum'
              : valueField.resolvedType
                ? valueField.resolvedType.name
                : valueField.type;
          repeated = valueField.repeated;
          resolvedType = valueField.resolvedType;
          isMap = valueField.map;
        }

        let fieldType = isMap ? Object : typeFromProto(typeName);
        if (!fieldType && !resolvedType) {
          throw new Error(`Can't find the type ${typeName}`);
        }
        if (!fieldType) {
          const nested = schemaFromMessage(
            resolvedType,
            `${prefix}${field.name}.`,
            repeated,
          );
          value = repeated ? new Schema(nested, { id: false }) : nested;
          if (repeated) value = { type: [value] };
          object[field.name] = value;
          continue;
        }

        if (typeName === 'enum') value.enum = Object.keys(resolvedType.values);

        const isObjectId = Object.prototype.hasOwnProperty.call(options, '(objectId)');
        const objectIdRef = options['(objectId)'];
        if (isObjectId) fieldType = ObjectId;
        if (objectIdRef) value.ref = objectIdRef;

        for (const option of ['lowercase', 'uppercase', 'trim', 'min', 'max']) {
          if (options[`(${option})`]) value[option] = true;
        }

        if (fieldType === Date) value.validate = sensibleDateValidator;
        value.type = fieldType;
        if (field.required || options['(required)']) value.required = true;
        if (repeated) value = { type: [value] };
        object[field.name] = value;
      }

      // protobufjs 7 models each proto3 `optional` field as a synthetic single-member
      // oneof named `_<field>`. protobufjs 5 had no such oneof, so skip it to keep the
      // field a plain optional path with no extra `_<field>` path or oneof hooks.
      type.oneofsArray
        .filter((oneof) => !oneof.isProto3Optional)
        .forEach((oneof) => {
          object[oneof.name] = String;
          const oneofPaths = oneof.oneof.map((fieldName) => `${prefix}${fieldName}`);
          oneOfRefs.push(constructOneOfMiddleware(prefix, oneof.name, oneofPaths));
          validators.push(
            constructOneOfValidator(`${prefix}${oneof.name}`, oneofPaths),
          );
        });

      completedSchemas.set(type, object);
      return object;
    }
  }
}

function typeFromProto(type) {
  switch (type) {
    case 'bool':
      return Boolean;
    case 'string':
    case 'bytes':
    case 'int64':
    case 'sint64':
    case 'fixed64':
    case 'sfixed64':
    case 'uint64':
    case 'enum':
    case 'Duration':
      return String;
    case 'int32':
    case 'sint32':
    case 'fixed32':
    case 'sfixed32':
    case 'uint32':
    case 'float':
    case 'double':
      return Number;
    case 'Any':
    case 'Struct':
    case 'JSONObject':
    case 'HybridObject':
    case 'BSONObject':
      return Object;
    case 'Timestamp':
      return Date;
    case 'ObjectId':
      return ObjectId;
  }
}

function constructOneOfMiddleware(prefix, oneofName, oneofPaths) {
  return function () {
    const pathInUse = this.get(`${prefix}${oneofName}`);
    if (!pathInUse) return;
    oneofPaths
      .filter((fieldPath) => `${prefix}${pathInUse}` !== fieldPath)
      .forEach((fieldPath) => this.set(fieldPath, undefined));
  };
}

function constructOneOfValidator(oneofName, paths) {
  return function () {
    const setPaths = paths.filter(
      (fieldPath) =>
        this.isInit(fieldPath) && this.get(fieldPath) && !isEmpty(this.get(fieldPath)),
    );
    if (setPaths.length > 1) {
      throw new Error(
        `Can only set one of the ${oneofName} paths. The following are set: ${setPaths.join(', ')}.`,
      );
    }
  };
}
