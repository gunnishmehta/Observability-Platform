/** @type {import('jest').Config} */
const config = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  roots: ['<rootDir>/tests'],
  testMatch: ['**/*.test.ts'],
  testPathIgnorePatterns: ['<rootDir>/tests/integration/'],
  collectCoverageFrom: ['src/**/*.ts'],
  coverageThreshold: { global: { lines: 80 } },
};

module.exports = config;
