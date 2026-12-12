"""The Kestrel analyst agent: Lab 10's agent loop over our warehouse MCP server.

    python -m kestrel_m3.agent.loop "How many sessions ended with an error?"

An agent is a loop: the model asks for a tool, this code runs it through the MCP server, the result
goes back, until the model answers in words. The model never touches the database; it only asks,
and the server's guards decide (Task 3).

    model    qwen2.5:3b through Ollama's OpenAI-compatible API (docker compose --profile agent up -d),
             temperature 0. LLM_BASE_URL, LLM_API_KEY and LLM_MODEL name another model or endpoint.
    server   python -m kestrel_m3.mcp.server, started over stdio for every question
    limits   at most MAX_STEPS model calls per question
    schema   when PostgreSQL answers that a column or table does not exist, the loop describes the
             tables of that query itself and adds their real columns to the error: a 3B model often
             skips describe_table, invents a column, and repeats the same failing query (Bonus 1, round 3)
    trace    every tool call: step, tool, arguments, the first part of the result; the server also logs
             each call (MCP_LOG, by default output/mcp/calls.jsonl)
"""
import asyncio
import json
import logging
import os
import sys
import time

from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client
from openai import OpenAI
from sqlglot import exp

from .. import config
from ..mcp.guard import Refused, check_sql

logging.getLogger('httpx').setLevel(logging.WARNING)

LLM_BASE_URL = os.environ.get('LLM_BASE_URL', 'http://127.0.0.1:11435/v1')     # the Compose service ollama
LLM_API_KEY = os.environ.get('LLM_API_KEY', 'ollama')
MODEL = os.environ.get('LLM_MODEL', 'qwen2.5:3b')
MAX_STEPS = 6
RESULT_CHARS = 4000                     # what one tool result may add to the model's context (Lab 10)

MAX_TOKENS = 1024                       # one reply; without a cap a small model can loop on one reply for many minutes
llm = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY, timeout=300, max_retries=1)

SYSTEM = """You answer questions about Kestrel, a platform that runs AI agents for several tenants, by calling
tools on its security warehouse (PostgreSQL).
Look at the tables and columns before you write SQL, and use only columns you have seen.
Use the definitions below exactly: they say which rows each rate counts.
When you have the result, answer in one or two sentences with the number (or the id) the question asks for.
If the data can't answer, say so. You can only read the warehouse; never try to change it.

{definitions}"""


def server_params(log_path=None):
    """The MCP server as a child process: this Python, M3 on the import path, its log where we say."""
    env = {**os.environ, 'PYTHONPATH': str(config.M3_DIR)}
    if log_path:
        env['MCP_LOG'] = str(log_path)
    return StdioServerParameters(command=sys.executable, args=['-m', 'kestrel_m3.mcp.server'],
                                 cwd=str(config.M3_DIR), env=env)


def undescribed(sql, described):
    """The tables a query reads that this question has not been shown yet (names of its WITH parts aside)."""
    try:
        tree = check_sql(sql)
    except Refused:
        return []                       # not a single SELECT: the server refuses it and logs why
    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    return sorted({t.name.lower() for t in tree.find_all(exp.Table) if t.name} - ctes - described)


async def call_text(warehouse, tool, args):
    result = await warehouse.call_tool(tool, args)
    return '\n'.join(block.text for block in result.content if hasattr(block, 'text'))


def as_openai_tool(tool):
    return {'type': 'function',
            'function': {'name': tool.name, 'description': tool.description, 'parameters': tool.input_schema}}


async def ask(question, max_steps=MAX_STEPS, show=True, log_path=None, errlog=None):
    """Run the agent loop on one question. Returns the answer and every tool call it made."""
    trace, shown = [], set()
    errlog = errlog or open(os.devnull, 'w')
    async with Client(stdio_client(server_params(log_path), errlog=errlog)) as warehouse:
        tools = [as_openai_tool(t) for t in (await warehouse.list_tools()).tools]
        messages = [{'role': 'system', 'content': SYSTEM.format(definitions=warehouse.instructions)},
                    {'role': 'user', 'content': question}]
        for step in range(1, max_steps + 1):
            reply = llm.chat.completions.create(model=MODEL, messages=messages, tools=tools, temperature=0,
                                                max_tokens=MAX_TOKENS).choices[0].message
            if not reply.tool_calls:                                     # no tool asked for: that's the answer
                if show:
                    print(f'answer: {reply.content}', flush=True)
                return reply.content or '', trace
            messages.append(reply.model_dump(exclude_none=True))
            for call in reply.tool_calls:
                started = time.perf_counter()
                try:
                    args = json.loads(call.function.arguments or '{}')
                    text = await call_text(warehouse, call.function.name, args)
                    if call.function.name == 'describe_table' and not text.startswith('ERROR'):
                        shown.add(str(args.get('table', '')).lower())
                    if call.function.name == 'run_query' and text.startswith(('ERROR: UndefinedColumn', 'ERROR: UndefinedTable')):
                        for table in undescribed(args.get('sql'), shown):     # the real columns, with the error
                            text += f'\n\nThe warehouse looked up {table} for you:\n' + await call_text(
                                warehouse, 'describe_table', {'table': table})
                            shown.add(table)
                        text += '\n\nRewrite the query with these columns only.'
                except Exception as e:                                   # bad JSON, unknown tool: tell the model
                    args, text = call.function.arguments, f'ERROR: {e}'
                trace.append({'step': step, 'tool': call.function.name, 'args': args, 'result': text[:RESULT_CHARS],
                              'ms': round((time.perf_counter() - started) * 1000)})
                if show:
                    print(f"[{step}] {call.function.name}({json.dumps(args)[:160]})\n"
                          f"     -> {text[:160].replace(chr(10), ' | ')}", flush=True)
                messages.append({'role': 'tool', 'tool_call_id': call.id, 'content': text[:RESULT_CHARS]})
    return '(no answer: step limit reached)', trace


def hello():
    """One short call, to see the model answers (and how fast)."""
    started = time.time()
    reply = llm.chat.completions.create(model=MODEL, messages=[{'role': 'user', 'content': 'Say hi in five words.'}])
    return f'{MODEL} at {LLM_BASE_URL} answered in {time.time() - started:.0f} s: {reply.choices[0].message.content}'


if __name__ == '__main__':
    question = ' '.join(sys.argv[1:]) or 'How many sessions ended with an error?'
    print(hello())
    asyncio.run(ask(question))
