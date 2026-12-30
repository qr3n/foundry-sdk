"""Common validation and control flow for local and persisted bot programs."""

import base64
import re
import regex
import json
from functools import lru_cache
from typing import Annotated, Any

from pydantic import Field, TypeAdapter, ValidationError

from .wire import Payload


@lru_cache(maxsize=64)
def pattern(value: str) -> TypeAdapter[str]:
    try:
        # Keep the linear-time Pydantic regex engine on both sides of the wire.
        return TypeAdapter(Annotated[str, Field(pattern=value)])
    except Exception as exc:
        raise ValueError("Invalid or unsupported flow pattern") from exc


def matches(pattern_text: str, text: str) -> bool:
    try:
        pattern(pattern_text).validate_python(text)
    except ValidationError:
        return False
    return True


class _Start(Payload):
    payload: str | None = Field(None, max_length=512)


class _Send(Payload):
    text: str = Field(min_length=1, max_length=4096, pattern=r"\S")


class _Test(Payload):
    text_contains:str|None=Field(default=None,min_length=1,max_length=4096)
    text: str | None = Field(None, max_length=4096)
    text_regex: str | None = Field(None, min_length=1, max_length=512)
    require_buttons: bool = False


class _Wait(_Test):
    timeout: float | None = Field(None, gt=0, le=86400)


class _Select(Payload):
    label: str | None = Field(None, min_length=1, max_length=512)
    label_regex: str | None = Field(None, min_length=1, max_length=512)
    row: int | None = Field(None, ge=0)
    col: int | None = Field(None, ge=0)
    index: int | None = Field(None, ge=0)
    data_b64: str | None = Field(None, min_length=1, max_length=512)
    button_type: str | None = Field(None, pattern="^(callback|inline|reply|url)$")


class _WaitButton(_Select):
    timeout: float | None = Field(None, gt=0, le=86400)


class _Sleep(Payload):
    seconds: float = Field(ge=0, le=86400)


class _Branch(_Test):
    then: list[dict]
    otherwise: list[dict] = []


class _Repeat(Payload):
    count: int = Field(ge=1, le=100)
    steps: list[dict] = Field(min_length=1)


class _Variable(Payload):
    name: str=Field(pattern="^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")

class _Capture(_Variable):
    regex:str=Field(min_length=1,max_length=512)

class _Set(_Variable):
    value:str|int|float|bool

class _Return(Payload):
    output:dict[str,str|int|float|bool]

class _Pause(Payload):
    name:str|None=Field(default=None,pattern="^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")

class _WaitAny(Payload):
    options:list[_Test]=Field(min_length=1,max_length=20)
    timeout:float|None=Field(default=None,gt=0,le=86400)

class _Media(_Wait):
    media_type:str=Field(min_length=1,max_length=64)

class _IfButton(_Select):
    then:list[dict]
    otherwise:list[dict]=[]

class _Switch(_Variable):
    cases:dict[str,list[dict]]
    otherwise:list[dict]=[]

class _Until(_Test):
    count:int=Field(ge=1,le=100)
    steps:list[dict]=Field(min_length=1)

CONTROL={"stop","branch","assert_message","switch","if_button","capture","set_var","return","repeat_until"}
WAITS={"wait_message","wait_button","wait_media","wait_edit","wait_any"}
VAR=re.compile(r"\$\{([a-zA-Z_][a-zA-Z0-9_]*)\}")

def expand(value:Any,variables:dict)->Any:
    if isinstance(value,dict):
        return {key:expand(v,variables) for key,v in value.items()}
    if not isinstance(value,str):
        return value
    match=VAR.fullmatch(value)
    if match:
        return variables[match[1]]
    return VAR.sub(lambda m:str(variables[m[1]]),value)

def render_step(raw:dict,ctx:dict)->dict:
    if raw["type"]!="send_text":
        return raw
    text=str(expand(raw["text"],ctx.get("variables",{})))
    if not text.strip() or len(text)>4096:
        raise ValueError("Invalid rendered text")
    return {**raw,"text":text}

def check_program(steps:list,assigned:set[str],message:bool|None=False)->tuple[set[str],bool|None,bool]:
    """Track variables and menu availability on every reachable continuation."""
    live=True
    for step in steps:
        kind=step["type"]
        if not live:
            raise ValueError("Unreachable step")
        if kind in {"return","set_var","send_text"}:
            values=step.get("output",{}).values() if kind=="return" else [step.get("value",step.get("text"))]
            if any(name not in assigned for v in values if isinstance(v,str) for name in VAR.findall(v)):
                raise ValueError("Undefined variable")
        if (kind in {"capture","if_button","assert_message","branch","click_button"} and not message) or (kind=="wait_edit" and message is False):
            raise ValueError("Step needs an incoming message")
        if kind in {"set_var","capture","pause"} and step.get("name"):
            assigned.add(step["name"])
        if kind=="switch" and step["name"] not in assigned:
            raise ValueError("Undefined switch variable")
        if kind in {"switch","if_button","branch"}:
            choices=list(step["cases"].values()) if kind=="switch" else [step["then"]]
            paths=[check_program(branch,assigned.copy(),message) for branch in [*choices,step["otherwise"]]]
            paths=[path for path in paths if path[2]]
            live=bool(paths)
            if live:
                assigned=set.intersection(*(path[0] for path in paths))
                message=False if any(path[1] is False for path in paths) else True if all(path[1] for path in paths) else None
        if kind=="repeat_until":
            assigned,message,live=check_program(step["steps"],assigned.copy(),message)
            if not message or not live: raise ValueError("Loop must produce a message")
        if kind in WAITS: message=True
        if kind=="click_button":message=None
        if kind in {"send_text","start"}:message=False
        if kind in {"return","stop"}:live=False
    return assigned,message,live

_TYPES = {
    "capture":_Capture, "set_var":_Set,"return":_Return,"pause":_Pause,
    "wait_edit":_Wait,"wait_media":_Media,"wait_any":_WaitAny,"switch":_Switch,
    "if_button":_IfButton,"repeat_until":_Until,
    "start": _Start,
    "send_text": _Send,
    "click_button": _Select,
    "wait_message": _Wait,
    "wait_button": _WaitButton,
    "sleep": _Sleep,
    "assert_message": _Test,
    "branch": _Branch,
    "repeat": _Repeat,
    "stop": Payload,
}


def validate_flow(flow: dict[str, Any]) -> dict[str, Any]:
    """Compile bounded repeats. Check all branches before the first side effect."""
    if not isinstance(flow, dict) or set(flow) != {"steps"} or not flow["steps"]:
        raise ValueError("A flow requires steps")
    if len(json.dumps(flow, allow_nan=False)) > 262144:
        raise ValueError("Flow too large")
    count = 0

    def parse(items: list, depth: int) -> list[dict]:
        nonlocal count
        if not isinstance(items, list) or depth > 8:
            raise ValueError("Invalid steps or excessive nesting")
        result = []
        for raw in items:
            count += 1
            if count > 100 or not isinstance(raw, dict):
                raise ValueError("Expected up to 100 expanded steps")
            kind = raw.get("type")
            if not isinstance(kind, str) or kind not in _TYPES:
                raise ValueError("Unknown step")
            if kind == "start" and count != 1:
                raise ValueError("Start must be first")
            model = _TYPES[kind].model_validate(
                {k: v for k, v in raw.items() if k != "type"}
            )
            args = model.model_dump(exclude_none=True)
            for key in ("label_regex", "text_regex"):
                if key in args:
                    pattern(args[key])
            if isinstance(model,_Capture):
                pattern(model.regex)
                try: regex.compile(model.regex)
                except regex.error as exc: raise ValueError("Invalid capture") from exc
            if isinstance(model,_WaitAny):
                for option in args["options"]:
                    if "text_regex" in option:pattern(option["text_regex"])
                    if not any(option.values()): raise ValueError("Empty option")
            if sum(key in args for key in ("text","text_regex","text_contains"))>1:
                raise ValueError("Choose one text selector")
            if isinstance(model, _Select):
                validate_selector(args)
            if isinstance(model, _Repeat):
                for _ in range(model.count):
                    result.extend(parse(model.steps, depth + 1))
                continue
            if isinstance(model,_Switch):
                args["cases"]={key:parse(value,depth+1) for key,value in model.cases.items()}
                args["otherwise"]=parse(model.otherwise,depth+1)
            if isinstance(model,_Until):
                begin=count
                args["steps"]=parse(model.steps,depth+1)
                count+=(count-begin+1)*(model.count-1)+1
                if count>100:raise ValueError("Loop exceeds step budget")
            if isinstance(model, (_Branch,_IfButton)):
                args["then"] = parse(model.then, depth + 1)
                args["otherwise"] = parse(model.otherwise, depth + 1)
            if (
                kind in ("branch", "assert_message","repeat_until")
                and not any(k in args for k in ("text", "text_regex","text_contains"))
                and not args.get("require_buttons")
            ):
                raise ValueError("Missing condition")
            result.append({"type": kind, **args})
        return result

    compiled = {"steps": parse(flow["steps"], 0)}
    if len(json.dumps(compiled, allow_nan=False)) > 262144:
        raise ValueError("Expanded flow too large")
    check_program(compiled["steps"],set())
    return compiled


def validate_selector(args: dict[str, Any]) -> None:
    if (args.get("row") is None) != (args.get("col") is None):
        raise ValueError("Supply both row and col")
    if (
        sum(
            args.get(k) is not None
            for k in ("row", "label", "label_regex", "index", "data", "data_b64")
        )
        != 1
    ):
        raise ValueError("Choose one button selector")
    for k in ("row", "col", "index"):
        n = args.get(k)
        if n is not None and (type(n) is not int or n < 0):
            raise ValueError("Invalid button coordinates")
    if args.get("data_b64") is not None:
        base64.b64decode(args["data_b64"], validate=True)


def message_matches(step:dict,message:dict)->bool:
    if not message or message.get("out"):
        return False
    if step.get("type")=="wait_any":
        return any(message_matches(option,message) for option in step["options"])
    text=message.get("text") or ""
    return (("text" not in step or step["text"]==text)
        and ("text_contains" not in step or step["text_contains"] in text)
        and ("text_regex" not in step or matches(step["text_regex"],text))
        and ("media_type" not in step or step["media_type"]==message.get("media_type"))
        and (not step.get("require_buttons") or any(message.get("buttons") or [])))

def control(step:dict,message:dict,remaining:list,context:dict|None=None)->bool:
    """Shared interpreter for side-effect-free instructions in all three modes."""
    from .models import BotMessage
    from .errors import ButtonNotFound
    kind=step["type"]
    if kind not in CONTROL: return False
    ctx=context if context is not None else {}
    variables=ctx.setdefault("variables",{})
    if kind=="stop":
        remaining.clear()
    elif kind=="return":
        ctx["output"]=expand(step["output"],variables)
        remaining.clear()
    elif kind=="capture":
        result=regex.search(step["regex"],message.get("text",""),timeout=.025)
        if not result:raise ValueError("Capture did not match")
        variables[step["name"]]=result.group(1 if result.re.groups else 0)
    elif kind=="set_var":
        variables[step["name"]]=expand(step["value"],variables)
    elif kind=="switch":
        remaining[:0]=step["cases"].get(str(variables[step["name"]]),step["otherwise"])
    elif kind=="repeat_until":
        iteration=step.get("iteration",0)
        if not iteration or not message_matches(step,message):
            if iteration>=step["count"]:raise ValueError("Repeat limit exceeded")
            remaining[:0]=[*step["steps"],{**step,"iteration":iteration+1}]
    elif kind=="if_button":
        try:
            BotMessage.from_dict(message).find_button(**{k:v for k,v in step.items() if k not in ("type","then","otherwise")})
            chosen="then"
        except ButtonNotFound:
            chosen="otherwise"
        remaining[:0]=step[chosen]
    else:
        if not message or message.get("out"):
            raise ValueError("Missing bot message")
        ok=message_matches(step,message)
        if kind=="branch":
            remaining[:0]=step["then" if ok else "otherwise"]
        elif not ok:
            raise ValueError("Message assertion failed")
    if len(json.dumps([variables,ctx.get("output")],allow_nan=False))>65536:
        raise ValueError("Variable budget exceeded")
    return True
