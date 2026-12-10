const globals = require('globals');

module.exports = [{
  files: ['**/*.cjs'],
  languageOptions: {
    ecmaVersion: 2022,
    sourceType: 'commonjs',
    globals: globals.node,
  },
  rules: {
    'no-undef': 'error',
    'no-unused-vars': ['error', { args: 'none', caughtErrorsIgnorePattern: '^_$' }],
  },
}];
